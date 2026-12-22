package scheduler

import (
	"context"
	"strconv"
	"strings"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// TopicAccountRequest is where the platform asks for a change in how an
// account is collected.
const TopicAccountRequest = "registry.account_request.v1"

// hotLock makes concurrent account requests count the hot pages in turn, so
// that together they can't exceed the cap (a transaction-scoped advisory
// lock).
const hotLock = 4_200_203

// AccountRequests makes scheduled pages hot, or not, as the platform asks:
// ACTION_UPDATE with TIER_HOT, or with any other tier. Everything else is
// counted and passed over. A page's request comes every day; a repeat
// changes nothing.
//
// The pages asked for are the ones clients watch, which is confidential
// (D-088): nothing here logs or returns one, only what became of it.
type AccountRequests struct {
	DB  *pgxpool.Pool
	Cfg config.HotPages
}

// Handle takes one record: an error means it wasn't applied and the
// consumer retries it.
func (a *AccountRequests) Handle(ctx context.Context, r *kgo.Record) error {
	outcome, err := a.take(ctx, r.Value)
	if err != nil {
		return err
	}
	metrics.AccountRequests.WithLabelValues(outcome).Inc()
	return nil
}

func (a *AccountRequests) take(ctx context.Context, value []byte) (outcome string, err error) {
	var m registryv1.AccountRequest
	if value == nil || proto.Unmarshal(value, &m) != nil {
		return "invalid", nil
	}
	if m.GetPlatform() != "fb" {
		return "other_platform", nil
	}
	if m.GetAction() != registryv1.Action_ACTION_UPDATE {
		return "other_action", nil
	}
	id, name := requestedPage(m.GetAccount())
	if id == 0 && name == "" {
		return "invalid", nil
	}
	err = pgx.BeginFunc(ctx, a.DB, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, hotLock); err != nil {
			return err
		}
		// The page's entries, the one in use first. A name counts only where
		// no id tells otherwise: names change hands.
		rows, err := tx.Query(ctx, `SELECT page_ref, hot_since IS NOT NULL FROM page_schedule
			WHERE page_id = $1 OR page_ref = 'id:' || $1::text
				OR (page_ref = 'v:' || $2 AND (page_id IS NULL OR $1 = 0))
				OR ($1 = 0 AND page_id = (SELECT page_id FROM pages WHERE lower(vanity) = $2))
			ORDER BY enabled DESC, hot_since IS NOT NULL DESC, page_ref`, id, name)
		if err != nil {
			return err
		}
		var refs []string
		hot := false // the entry in use is
		var ref string
		var isHot bool
		if _, err := pgx.ForEachRow(rows, []any{&ref, &isHot}, func() error {
			hot = hot || (isHot && len(refs) == 0)
			refs = append(refs, ref)
			return nil
		}); err != nil {
			return err
		}
		if len(refs) == 0 {
			outcome = "unknown_page"
			return nil
		}
		if m.GetTier() != registryv1.Tier_TIER_HOT {
			tag, err := tx.Exec(ctx, `UPDATE page_schedule SET hot_since = NULL WHERE page_ref = ANY($1) AND hot_since IS NOT NULL`, refs)
			if outcome = "normal"; tag.RowsAffected() == 0 {
				outcome = "unchanged"
			}
			return err
		}
		if hot {
			outcome = "unchanged"
			return nil
		}
		var others int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM page_schedule WHERE hot_since IS NOT NULL AND page_ref <> ALL($1)`, refs).Scan(&others); err != nil {
			return err
		}
		if a.Cfg.Max > 0 && others >= a.Cfg.Max {
			outcome = "full"
			return nil
		}
		outcome = "hot"
		// Once is enough for a page scheduled twice.
		_, err = tx.Exec(ctx, `UPDATE page_schedule SET
				hot_since = CASE WHEN page_ref = $2 THEN now() END,
				next_run_at = CASE WHEN page_ref = $2 THEN least(next_run_at, now() + make_interval(secs => $3)) ELSE next_run_at END
			WHERE page_ref = ANY($1)`, refs, refs[0], a.Cfg.Interval.Seconds())
		return err
	})
	return outcome, err
}

// requestedPage is the page id and the username (lowercase) a request gives
// for its account, 0 and "" for one it doesn't.
func requestedPage(a *contentv1.AccountRef) (id int64, name string) {
	for _, s := range []string{strings.TrimPrefix(a.GetId(), "fb:account:"), a.GetNativeId(), strings.TrimPrefix(a.GetHandle(), "@"), a.GetUrl()} {
		ref, err := task.NormalizeRef(s)
		if err != nil {
			continue // empty, or no account; the error quotes it
		}
		if n, ok := strings.CutPrefix(ref, "id:"); ok && id == 0 {
			id, _ = strconv.ParseInt(n, 10, 64)
		} else if n, ok := strings.CutPrefix(ref, "v:"); ok && name == "" {
			name = n
		}
	}
	return id, name
}

// hotGauges publishes how many pages are hot, against the cap, and how many
// of the scheduled ones (enabled, not resting) are late: their check is over
// an hour overdue, counted from the last job that got an answer, or from
// when the page became hot. An answer is a timeline read, or word that the
// page is gone; the job's status alone doesn't tell, since a check that was
// blocked throughout ends as partial too. A page that is gone (its job
// failed) is visited at its usual interval, so it is late only past that.
func (p *Planner) hotGauges(ctx context.Context) error {
	h := p.Cfg.Scheduler.HotPages
	if !h.Enabled {
		return nil
	}
	var hot, scheduled, late int64
	if err := p.DB.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE active), count(*) FILTER (WHERE active AND checked_at < now() - allowed)
		FROM (
			SELECT s.enabled AND (s.paused_until IS NULL OR s.paused_until < now()) AS active,
				greatest(s.created_at, s.hot_since, j.finished_at) AS checked_at,
				make_interval(secs => 3600 + CASE WHEN j.status = 'failed' THEN greatest($1::float8, s.interval_seconds) ELSE $1::float8 END) AS allowed
			FROM page_schedule s LEFT JOIN LATERAL (
				SELECT finished_at, status FROM jobs
				WHERE page_ref = s.page_ref AND created_at > now() - interval '7 days' AND finished_at IS NOT NULL
					AND ((counters->>'pages_fetched')::bigint > 0 OR (counters->>'posts')::bigint > 0
						OR (counters->>'pages_unavailable')::bigint > 0 OR (counters->>'pages_no_feed')::bigint > 0)
				ORDER BY finished_at DESC LIMIT 1
			) j ON true
			WHERE s.hot_since IS NOT NULL
		) h`, h.Interval.Seconds()).Scan(&hot, &scheduled, &late); err != nil {
		return err
	}
	metrics.HotPages.Set(float64(hot))
	metrics.HotPagesMax.Set(float64(h.Max))
	metrics.HotPagesScheduled.Set(float64(scheduled))
	metrics.HotPagesLate.Set(float64(late))
	return nil
}
