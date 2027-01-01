package scheduler

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
)

// DormantTier is the tier of pages that have not posted for DormantAfter.
const DormantTier = "T4"

// TierFor picks the tier and interval for a page posting postsPerDay, last
// at lastPost (nil when it never posted).
func TierFor(c config.Scheduler, postsPerDay float64, lastPost *time.Time, now time.Time) (string, time.Duration) {
	if c.DormantAfter > 0 && (lastPost == nil || now.Sub(*lastPost) > c.DormantAfter) {
		return DormantTier, c.DormantInterval
	}
	for _, t := range c.Tiers {
		if postsPerDay >= t.MinPostsPerDay {
			return t.Name, t.Interval
		}
	}
	if n := len(c.Tiers); n > 0 {
		return c.Tiers[n-1].Name, c.Tiers[n-1].Interval
	}
	return "T2", c.DefaultInterval
}

// PostingRate is posts per day over window, or over the span actually
// stored when the page's known history is shorter (a new page, a short
// backfill), but never less than a day.
func PostingRate(recent int64, first *time.Time, window time.Duration, now time.Time) float64 {
	span := window
	if first != nil && now.Sub(*first) < span {
		span = max(now.Sub(*first), 24*time.Hour)
	}
	return float64(recent) / span.Hours() * 24
}

// Adaptive keeps scheduled pages' tiers and post refreshes up to date.
type Adaptive struct {
	DB  *pgxpool.Pool
	Cfg *config.Config
	Now func() time.Time
}

func (a *Adaptive) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now().UTC()
}

// maxRefreshAge is the age after which a post is neither refreshed nor
// recrawled.
func maxRefreshAge(c config.PostRefresh) time.Duration {
	var m time.Duration
	for _, w := range c.Windows {
		m = max(m, w.MaxAge)
	}
	for _, r := range c.RecrawlAt {
		m = max(m, r)
	}
	return m
}

// AfterJob runs once a job on pageID has finished and its data is stored:
// it re-tiers the page from its posting rate, scores it (Score: reach,
// relevance, activity) and registers its recent posts for comment
// refresh. Pages that are not scheduled are left alone.
func (a *Adaptive) AfterJob(ctx context.Context, pageID int64) error {
	sc := a.Cfg.Scheduler
	now := a.now()
	var scheduled bool
	if err := a.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM page_schedule WHERE page_id = $1 AND enabled)`, pageID).
		Scan(&scheduled); err != nil || !scheduled {
		return err
	}
	window := sc.RateWindow
	if window <= 0 {
		window = 14 * 24 * time.Hour
	}
	var recent int64
	var last, first *time.Time
	// The page's known history starts at the oldest post its timeline scans
	// reached (crawl_cursors), not at the oldest post of the lookback.
	if err := a.DB.QueryRow(ctx, `SELECT count(*) FILTER (WHERE post_created_at > $2), max(post_created_at),
			(SELECT oldest_seen_at FROM crawl_cursors WHERE scope_type = 'page_timeline' AND scope_id = $1 AND ordering = 'default')
		FROM posts WHERE page_id = $1 AND post_created_at > $3`,
		pageID, now.Add(-window), now.Add(-max(window, sc.DormantAfter))).Scan(&recent, &last, &first); err != nil {
		return err
	}
	rate := PostingRate(recent, first, window, now)
	tier, interval := TierFor(sc, rate, last, now)
	if interval <= 0 {
		interval = max(sc.DefaultInterval, time.Hour)
	}
	secs := int(interval.Seconds())
	var followers int64
	var rel *float64
	var listed bool
	if err := a.DB.QueryRow(ctx, `SELECT coalesce(p.followers_count, 0), p.relevance_score, bool_or(s.source = 'api')
		FROM page_schedule s LEFT JOIN pages p ON p.page_id = s.page_id WHERE s.page_id = $1
		GROUP BY p.followers_count, p.relevance_score`, pageID).Scan(&followers, &rel, &listed); errors.Is(err, pgx.ErrNoRows) {
		return nil // unscheduled since the check above
	} else if err != nil {
		return err
	}
	score, scoreTier := Score(followers, rel, listed, rate, tier == DormantTier)
	if _, err := a.DB.Exec(ctx, `UPDATE page_schedule SET posts_per_day = $2, last_post_at = $3,
			score = $7, score_tier = $8,
			tier_changed_at = CASE WHEN tier IS DISTINCT FROM $4 THEN $6 ELSE tier_changed_at END,
			tier = $4,
			next_run_at = CASE WHEN adaptive AND $5 < interval_seconds
				THEN LEAST(next_run_at, $6 + make_interval(secs => $5)) ELSE next_run_at END,
			interval_seconds = CASE WHEN adaptive THEN $5 ELSE interval_seconds END
		WHERE page_id = $1`, pageID, rate, last, tier, secs, now, score, scoreTier); err != nil {
		return err
	}
	if !sc.PostRefresh.Enabled {
		return nil
	}
	oldest := now.Add(-maxRefreshAge(sc.PostRefresh))
	if _, err := a.DB.Exec(ctx, `DELETE FROM post_refresh WHERE page_id = $1 AND post_created_at < $2`, pageID, oldest); err != nil {
		return err
	}
	// On a less important page, posts that had their last look are done. An
	// older post is registered only while its comments were never read.
	read := oldest
	if last, err := a.lastLook(ctx, pageID, false); err != nil {
		return err
	} else if last > 0 {
		read = now.Add(-last)
		if _, err := a.DB.Exec(ctx, `DELETE FROM post_refresh r USING posts p
			WHERE r.page_id = $1 AND r.post_created_at <= $2 AND p.post_created_at = r.post_created_at AND p.post_id = r.post_id
			  AND p.comments_synced_at IS NOT NULL
			  AND greatest(r.last_refresh_at, p.comments_synced_at) >= r.post_created_at + make_interval(secs => $3)`,
			pageID, read, last.Seconds()); err != nil {
			return err
		}
	}
	// Posts younger than the timeline overlap are re-read by every scan;
	// their first refresh is due once they age out of it.
	// A second row of a post, stored before each had one time
	// (store.PostTimes), is not the one to refresh.
	_, err := a.DB.Exec(ctx, `INSERT INTO post_refresh (post_id, page_id, post_created_at, next_refresh_at, last_comment_count)
		SELECT p.post_id, p.page_id, p.post_created_at, p.post_created_at + make_interval(secs => $3), p.comments_collected
		FROM posts p LEFT JOIN post_index i ON i.post_id = p.post_id
		WHERE p.page_id = $1 AND p.post_created_at > $2 AND (p.post_created_at > $4 OR p.comments_synced_at IS NULL) AND p.status = 'visible'
		  AND p.post_created_at = coalesce(i.post_created_at, p.post_created_at)
		ON CONFLICT (post_id) DO NOTHING`, pageID, oldest, sc.IncrementalOverlap.Seconds(), read)
	return err
}

// lastLook is the age at which the page's posts get their last refresh, 0
// when they follow the windows and recrawl ages (hot: clients watch the page).
func (a *Adaptive) lastLook(ctx context.Context, pageID int64, hot bool) (time.Duration, error) {
	last := a.Cfg.Scheduler.PostRefresh.LastLook
	if last <= 0 || hot {
		return 0, nil
	}
	if less, err := store.LessImportant(ctx, a.DB, pageID); err != nil || !less {
		return 0, err
	}
	return last, nil
}

type dueRefresh struct {
	postID                      int64
	pageID                      int64
	created                     time.Time
	refreshes, unchanged        int
	recrawls                    int
	lastCount, collected, total *int64
	feedbackID, permalink       *string
	newestComment               *time.Time
	read                        bool       // its comments were read since the last refresh was sent
	last                        *time.Time // when that was
	synced                      *time.Time // when its comments were last read
}

// DueRefreshes plans up to PostRefresh.MaxPerJob due refreshes of pageID
// (in tier; hot when clients watch it). It changes nothing: commit, called
// once the job carrying the refreshes was dispatched, records them and
// schedules the next ones, so a failed dispatch leaves them due. Posts past
// every window are dropped by commit too.
func (a *Adaptive) DueRefreshes(ctx context.Context, pageID int64, tier string, hot bool) (roots []dispatch.PostRoot, commit func(context.Context) error, err error) {
	pr := a.Cfg.Scheduler.PostRefresh
	noop := func(context.Context) error { return nil }
	if !pr.Enabled || pageID == 0 || pr.MaxPerJob <= 0 {
		return nil, noop, nil
	}
	if hot {
		pr.MinInterval = 0
	}
	if pr.LastLook, err = a.lastLook(ctx, pageID, hot); err != nil {
		return nil, noop, err
	}
	now := a.now()
	rows, err := a.DB.Query(ctx, `SELECT r.post_id, r.post_created_at, r.refreshes, r.unchanged, r.recrawls, r.last_comment_count,
			p.comments_collected, p.comment_count_total, p.feedback_id, p.permalink, coalesce(p.comments_synced_at > r.last_refresh_at, false), r.last_refresh_at, p.comments_synced_at,
			(SELECT max(c.created_at) FROM comments c WHERE c.post_created_at = r.post_created_at AND c.post_id = r.post_id)
		FROM post_refresh r JOIN posts p ON p.post_created_at = r.post_created_at AND p.post_id = r.post_id
		WHERE r.page_id = $1 AND r.next_refresh_at <= $2
		ORDER BY r.next_refresh_at LIMIT $3`, pageID, now, pr.MaxPerJob)
	if err != nil {
		return nil, noop, err
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (dueRefresh, error) {
		d := dueRefresh{pageID: pageID}
		return d, r.Scan(&d.postID, &d.created, &d.refreshes, &d.unchanged, &d.recrawls, &d.lastCount,
			&d.collected, &d.total, &d.feedbackID, &d.permalink, &d.read, &d.last, &d.synced, &d.newestComment)
	})
	if err != nil {
		return nil, noop, err
	}
	var batch pgx.Batch
	kinds := map[string]float64{}
	for _, d := range list {
		act, root, next, unchanged, recrawls := plan(pr, tier, d, now)
		switch act {
		case actDrop:
			batch.Queue(`DELETE FROM post_refresh WHERE post_id = $1`, d.postID)
		case actPostpone:
			batch.Queue(`UPDATE post_refresh SET next_refresh_at = $2 WHERE post_id = $1`, d.postID, next)
		default:
			batch.Queue(`UPDATE post_refresh SET next_refresh_at = $2, last_refresh_at = $3,
				refreshes = refreshes + 1, unchanged = $4, recrawls = $5, last_comment_count = $6 WHERE post_id = $1`,
				d.postID, next, now, unchanged, recrawls, d.collected)
			roots = append(roots, root)
			kind := "refresh"
			switch {
			case root.Mode == fbv1.CrawlMode_CRAWL_MODE_RECRAWL:
				kind = "recrawl"
			case pr.LastLook > 0 && now.Sub(d.created) >= pr.LastLook && d.synced != nil:
				kind = "last"
			}
			kinds[kind]++
		}
	}
	commit = func(ctx context.Context) error {
		if batch.Len() == 0 {
			return nil
		}
		if err := a.DB.SendBatch(ctx, &batch).Close(); err != nil {
			return err
		}
		for k, n := range kinds {
			metrics.PostRefreshes.WithLabelValues(k).Add(n)
		}
		return nil
	}
	return roots, commit, nil
}

func val[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}

type action int

const (
	actRun      action = iota // run a refresh now
	actPostpone               // nothing now; come back at next
	actDrop                   // too old: forget the post
)

// plan decides one due refresh: run it (and when the next is due),
// postpone it to the next recrawl age, or drop the post. With pr.LastLook
// (the page is less important) the post is read for the last time at that
// age, and never recrawled.
func plan(pr config.PostRefresh, tier string, d dueRefresh, now time.Time) (act action, root dispatch.PostRoot, next time.Time, unchanged, recrawls int) {
	age := now.Sub(d.created)
	collected := val(d.collected)
	var lastLook time.Time // when it is due, if it is
	if pr.LastLook > 0 {
		pr.RecrawlAt = nil
		if age < pr.LastLook || d.synced != nil { // one never read follows the windows until it is
			lastLook = d.created.Add(pr.LastLook)
		}
	}
	ending := !lastLook.IsZero() && !now.Before(lastLook)
	if ending && (!d.synced.Before(lastLook) || d.last != nil && !d.last.Before(lastLook)) {
		return actDrop, root, next, d.unchanged, d.recrawls
	}
	unchanged = d.unchanged
	if d.refreshes > 0 && d.read { // one still waiting, or lost, tells nothing
		if d.lastCount != nil && collected == *d.lastCount {
			unchanged++
		} else {
			unchanged = 0
		}
	}
	// Recrawl once per recrawl age reached; ages passed together (a post
	// registered late) count as one recrawl.
	recrawls = d.recrawls
	recrawl := false
	for recrawls < len(pr.RecrawlAt) && age >= pr.RecrawlAt[recrawls] {
		recrawls++
		recrawl = true
	}
	busy := collected >= pr.RecrawlMinComments
	recrawl = recrawl && busy

	var win *config.RefreshWindow
	for i := range pr.Windows {
		if w := &pr.Windows[i]; age < w.MaxAge && (len(w.Tiers) == 0 || contains(w.Tiers, tier)) {
			win = w
			break
		}
	}
	if win != nil {
		backoff := math.Pow(2, float64(min(unchanged, max(pr.MaxBackoff, 0))))
		next = now.Add(max(time.Duration(float64(win.Interval)*backoff), pr.MinInterval))
	}
	// Planned when its page was hot, or before min_interval was set.
	early := !recrawl && !ending && win != nil && d.last != nil && d.last.Add(pr.MinInterval).After(now)
	if early {
		next = d.last.Add(pr.MinInterval)
	}
	if recrawls < len(pr.RecrawlAt) && busy {
		if at := d.created.Add(pr.RecrawlAt[recrawls]); next.IsZero() || at.Before(next) {
			next = at
		}
	}
	switch {
	case ending:
		next = time.Time{}
	case !lastLook.IsZero() && (next.IsZero() || next.After(lastLook)):
		next = lastLook
	}
	if early || !recrawl && !ending && win == nil {
		if next.IsZero() {
			return actDrop, root, next, unchanged, recrawls
		}
		return actPostpone, root, next, unchanged, recrawls
	}
	if next.IsZero() {
		next = now.Add(24 * time.Hour) // last visit; the post is dropped then
	}

	// The post is older than the timeline scan, so its stored count is the
	// last one known: seen = reported, and the incremental pass does not
	// take the gap between top-level comments and the total (replies) for
	// growth. Replies added to old threads are caught by the recrawls.
	reported := val(d.total)
	sc := &taskv1.PostScope{PostId: d.postID, PageId: d.pageID, PostCreatedAt: timestamppb.New(d.created),
		FeedbackId: val(d.feedbackID), ReportedCommentCount: reported, Permalink: val(d.permalink), CommentsSeen: reported}
	if sc.FeedbackId == "" {
		sc.FeedbackId = parse.FeedbackID(d.postID)
	}
	mode := fbv1.CrawlMode_CRAWL_MODE_RECRAWL
	if !recrawl {
		mode = fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL
		if d.newestComment == nil {
			mode = fbv1.CrawlMode_CRAWL_MODE_FULL // nothing stored yet: read it all
		} else {
			sc.CommentsWatermark = timestamppb.New(*d.newestComment)
		}
	}
	return actRun, dispatch.PostRoot{Mode: mode, Scope: sc}, next, unchanged, recrawls
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
