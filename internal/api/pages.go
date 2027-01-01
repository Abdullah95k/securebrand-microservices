package api

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
)

// Page is the API view of a page.
type Page struct {
	PageID     int64    `json:"page_id"`
	Vanity     *string  `json:"vanity,omitempty"`
	URL        *string  `json:"url,omitempty"`
	Name       *string  `json:"name,omitempty"`
	Categories []string `json:"categories,omitempty"`
	// Kind is what the page's profile reads as: page, profile (a person)
	// or unknown.
	Kind           string          `json:"kind"`
	Intro          *string         `json:"intro,omitempty"`
	FollowersCount *int64          `json:"followers_count,omitempty"`
	LikesCount     *int64          `json:"likes_count,omitempty"`
	Verified       *bool           `json:"verified,omitempty"`
	ProfilePicURL  *string         `json:"profile_pic_url,omitempty"`
	CoverURL       *string         `json:"cover_url,omitempty"`
	Contact        json.RawMessage `json:"contact,omitempty"`
	// Websites and SocialLinks are every website the page lists, and its
	// accounts on other networks ([{network, url, handle}]).
	Websites      []string        `json:"websites,omitempty"`
	SocialLinks   json.RawMessage `json:"social_links,omitempty"`
	Status        string          `json:"status"`
	FirstSeenAt   time.Time       `json:"first_seen_at"`
	LastScrapedAt *time.Time      `json:"last_scraped_at,omitempty"`
}

func (s *Server) pageByID(ctx context.Context, id int64) (*Page, error) {
	var p Page
	err := s.ReadDB.QueryRow(ctx, `SELECT page_id, vanity, url, name, categories, kind, intro, followers_count, likes_count,
		verified, profile_pic_url, cover_url, contact, websites, social_links, status, first_seen_at, last_scraped_at
		FROM pages WHERE page_id = $1`, id).
		Scan(&p.PageID, &p.Vanity, &p.URL, &p.Name, &p.Categories, &p.Kind, &p.Intro, &p.FollowersCount, &p.LikesCount,
			&p.Verified, &p.ProfilePicURL, &p.CoverURL, &p.Contact, &p.Websites, &p.SocialLinks, &p.Status, &p.FirstSeenAt, &p.LastScrapedAt)
	if err != nil {
		return nil, err
	}
	return &p, nil
}

// resolvePage maps the {page} path parameter (id, vanity or URL-escaped
// reference) to a page id and normalised reference.
func (s *Server) resolvePage(w http.ResponseWriter, r *http.Request) (int64, string, bool) {
	ref, err := task.NormalizeRef(chi.URLParam(r, "page"))
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid page", err.Error())
		return 0, "", false
	}
	id, ok := s.Dispatch.ResolvePageID(r.Context(), ref)
	if !ok {
		problem(w, http.StatusNotFound, "unknown page", "the page has not been scraped yet")
		return 0, ref, false
	}
	return id, ref, true
}

type registerReq struct {
	Page     string `json:"page"`
	Schedule *struct {
		Enabled       *bool `json:"enabled,omitempty"`
		IntervalHours *int  `json:"interval_hours,omitempty"`
	} `json:"schedule,omitempty"`
	// Backfill runs a full crawl now. By default only for a page that has
	// had no job yet, so registering a list again starts nothing twice,
	// while a registration whose backfill failed to start gets it on retry.
	Backfill *bool `json:"backfill,omitempty"`
	// Important marks the page, also one registered before: nothing of it is
	// left out (crawler.less_important). Left out, the mark stays as it is.
	Important *bool `json:"important,omitempty"`
	CrawlOptions
}

// registerPage adds a page to the schedule and starts its backfill.
func (s *Server) registerPage(w http.ResponseWriter, r *http.Request) {
	var req registerReq
	if err := decode(r, &req); err != nil {
		problem(w, http.StatusBadRequest, "invalid body", err.Error())
		return
	}
	ref, err := task.NormalizeRef(req.Page)
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid page", err.Error())
		return
	}
	backfillLim, err := s.limits(req.CrawlOptions, true)
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid options", err.Error())
		return
	}
	interval := s.Cfg.Scheduler.DefaultInterval
	enabled, adaptive := true, true
	if req.Schedule != nil {
		if req.Schedule.IntervalHours != nil {
			adaptive = false // an explicit interval is kept; tiers no longer move it
			if *req.Schedule.IntervalHours < 1 || *req.Schedule.IntervalHours > 24*30 {
				problem(w, http.StatusBadRequest, "invalid schedule", "interval_hours must be between 1 and 720")
				return
			}
			interval = time.Duration(*req.Schedule.IntervalHours) * time.Hour
		}
		if req.Schedule.Enabled != nil {
			enabled = *req.Schedule.Enabled
		}
	}
	opts, _ := json.Marshal(req.CrawlOptions)
	c := clientFrom(r.Context())
	next := time.Now().Add(interval + time.Duration(rand.Int64N(int64(interval)/10+1)))
	var maxAge *int
	if req.MaxAgeDays != nil {
		maxAge = req.MaxAgeDays
	}
	var sch dispatch.Scheduled
	err = pgx.BeginFunc(r.Context(), s.DB, func(tx pgx.Tx) error {
		var err error
		sch, err = dispatch.Register(r.Context(), tx, dispatch.ScheduleEntry{Ref: ref, Enabled: enabled, Interval: interval,
			NextRun: next, Options: opts, MaxAgeDays: maxAge, MaxPosts: req.MaxPosts, Adaptive: adaptive, Source: "api",
			Important: req.Important != nil && *req.Important})
		if err != nil {
			return err
		}
		_, err = tx.Exec(r.Context(), `INSERT INTO page_registrations (api_client_id, page_ref) VALUES ($1,$2) ON CONFLICT DO NOTHING`, c.ID, ref)
		return err
	})
	if err != nil {
		serverError(w, err)
		return
	}
	resp := map[string]any{"page_ref": ref, "created": sch.Created, "schedule": map[string]any{"enabled": sch.Enabled,
		"interval_seconds": sch.IntervalSeconds, "next_run_at": sch.NextRun, "adaptive": sch.Adaptive, "important": sch.Important}}
	if (req.Backfill == nil && sch.NeverRun) || (req.Backfill != nil && *req.Backfill) {
		// The client's own backfill of the page still under way is returned
		// (backfill_reused), not started again: each is a full read of up to
		// years of posts. Requests racing each other (a retry, a parallel
		// import) share an idempotency key for the minute and start one.
		j, created, err := s.ownBackfill(r.Context(), c.ID, ref)
		if err == nil && j == nil {
			j, created, err = s.Dispatch.Create(r.Context(), dispatch.Request{ClientID: &c.ID, Kind: dispatch.KindBackfill,
				Lane: taskv1.Lane_LANE_P2, Mode: "full", PageRef: ref, Limits: backfillLim,
				Params:         map[string]any{"page": req.Page},
				IdempotencyKey: "backfill:" + ref + ":" + strconv.FormatInt(time.Now().Unix()/60, 10)}, 0)
		}
		if err != nil {
			serverError(w, err)
			return
		}
		resp["backfill_job"] = j
		if !created {
			resp["backfill_reused"] = true
		} else {
			_, _ = s.DB.Exec(r.Context(), `UPDATE page_schedule SET last_job_id = $2 WHERE page_ref = $1`, ref, j.ID)
		}
	}
	writeJSON(w, http.StatusCreated, resp)
}

// ownBackfill returns the client's backfill of the page still under way,
// or nil.
func (s *Server) ownBackfill(ctx context.Context, client uuid.UUID, ref string) (*dispatch.Job, bool, error) {
	var id uuid.UUID
	err := s.DB.QueryRow(ctx, `SELECT job_id FROM jobs WHERE page_ref = $1 AND api_client_id = $2 AND kind = 'backfill'
		AND status IN ('queued','running','finalizing') ORDER BY created_at DESC LIMIT 1`, ref, client).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	j, err := s.Dispatch.Get(ctx, id)
	return j, false, err
}

type scheduleView struct {
	PageRef         string          `json:"page_ref"`
	PageID          *int64          `json:"page_id,omitempty"`
	Enabled         bool            `json:"enabled"`
	Tier            string          `json:"tier"`
	IntervalSeconds int             `json:"interval_seconds"`
	NextRunAt       time.Time       `json:"next_run_at"`
	LastRunAt       *time.Time      `json:"last_run_at,omitempty"`
	Options         json.RawMessage `json:"options,omitempty"`
	Failures        int             `json:"consecutive_failures"`
	Adaptive        bool            `json:"adaptive"`
	// Important is the mark set through the API, nothing else: pages that
	// count as important for another reason aren't told apart here.
	Important   bool       `json:"important"`
	PostsPerDay *float64   `json:"posts_per_day,omitempty"`
	LastPostAt  *time.Time `json:"last_post_at,omitempty"`
	// Source is "api" (registered by a client), "discovery" (added by a
	// keyword search, DiscoveredByKeywordID) or "mention" (mentioned by our
	// posts and comments, or proposed by another tool, and checked public:
	// DiscoveredVia says why).
	Source                string          `json:"source"`
	DiscoveredAt          *time.Time      `json:"discovered_at,omitempty"`
	DiscoveredByKeywordID *int64          `json:"discovered_by_keyword_id,omitempty"`
	DiscoveredVia         json.RawMessage `json:"discovered_via,omitempty"`
}

const scheduleColumns = `s.page_ref, s.page_id, s.enabled, s.tier, s.interval_seconds, s.next_run_at, s.last_run_at, s.options,
	s.consecutive_failures, s.adaptive, s.posts_per_day, s.last_post_at, s.source, s.discovered_at, s.discovered_by_keyword_id,
	s.discovered_via, s.important`

func scanSchedule(row pgx.Row) (scheduleView, error) {
	var v scheduleView
	err := row.Scan(&v.PageRef, &v.PageID, &v.Enabled, &v.Tier, &v.IntervalSeconds, &v.NextRunAt, &v.LastRunAt, &v.Options,
		&v.Failures, &v.Adaptive, &v.PostsPerDay, &v.LastPostAt, &v.Source, &v.DiscoveredAt, &v.DiscoveredByKeywordID,
		&v.DiscoveredVia, &v.Important)
	return v, err
}

func (s *Server) listPages(w http.ResponseWriter, r *http.Request) {
	c := clientFrom(r.Context())
	q := `SELECT ` + scheduleColumns + ` FROM page_schedule s`
	args := []any{}
	if !c.Has(ScopeAdmin) {
		q += ` JOIN page_registrations r ON r.page_ref = s.page_ref AND r.api_client_id = $1`
		args = append(args, c.ID)
	}
	if src := r.URL.Query().Get("source"); src != "" {
		if src != "api" && src != "discovery" && src != "mention" {
			problem(w, http.StatusBadRequest, "invalid source", "source is api, discovery or mention")
			return
		}
		args = append(args, src)
		q += ` WHERE s.source = $` + strconv.Itoa(len(args))
	}
	args = append(args, limitParam(r))
	q += ` ORDER BY s.page_ref LIMIT $` + strconv.Itoa(len(args))
	rows, err := s.ReadDB.Query(r.Context(), q, args...)
	if err != nil {
		serverError(w, err)
		return
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (scheduleView, error) { return scanSchedule(row) })
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"pages": out})
}

func (s *Server) getPage(w http.ResponseWriter, r *http.Request) {
	id, ref, ok := s.resolvePage(w, r)
	if !ok {
		return
	}
	p, err := s.pageByID(r.Context(), id)
	if err != nil {
		serverError(w, err)
		return
	}
	out := map[string]any{"page": p, "page_ref": ref}
	v, err := scanSchedule(s.ReadDB.QueryRow(r.Context(), `SELECT `+scheduleColumns+`
		FROM page_schedule s WHERE s.page_id = $1 OR s.page_ref = $2 LIMIT 1`, id, ref))
	if err == nil {
		out["schedule"] = v
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) updatePage(w http.ResponseWriter, r *http.Request) {
	ref, err := task.NormalizeRef(chi.URLParam(r, "page"))
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid page", err.Error())
		return
	}
	var req struct {
		Enabled       *bool `json:"enabled,omitempty"`
		IntervalHours *int  `json:"interval_hours,omitempty"`
		// Adaptive true hands the interval back to the adaptive tiers.
		Adaptive *bool `json:"adaptive,omitempty"`
		// Important marks the page (registerReq), false takes the mark off.
		Important *bool `json:"important,omitempty"`
	}
	if err := decode(r, &req); err != nil {
		problem(w, http.StatusBadRequest, "invalid body", err.Error())
		return
	}
	var interval *int
	if req.IntervalHours != nil {
		if *req.IntervalHours < 1 || *req.IntervalHours > 720 {
			problem(w, http.StatusBadRequest, "invalid schedule", "interval_hours must be between 1 and 720")
			return
		}
		v := *req.IntervalHours * 3600
		interval = &v
	}
	// The schedule is shared by every client registered to the page: only
	// a registered client (or an admin) may change it, and while others are
	// registered too, it may only crawl more (enable, shorten), as a second
	// registration does; disabling or slowing it down is the admin's.
	c := clientFrom(r.Context())
	if !c.Has(ScopeAdmin) {
		var mine *bool
		var others, current int
		// The same rows the update below matches: by reference, or by page
		// id for a page registered under its vanity.
		if err := s.DB.QueryRow(r.Context(), `SELECT bool_or(g.api_client_id = $1),
				count(DISTINCT g.api_client_id) FILTER (WHERE g.api_client_id <> $1), coalesce(min(p.interval_seconds), 0)
			FROM page_schedule p LEFT JOIN page_registrations g ON g.page_ref = p.page_ref
			WHERE p.page_ref = $2 OR p.page_id::text = $3`,
			c.ID, ref, strings.TrimPrefix(ref, "id:")).Scan(&mine, &others, &current); err != nil {
			serverError(w, err)
			return
		}
		if mine == nil || !*mine {
			problem(w, http.StatusNotFound, "not registered", "page is not registered")
			return
		}
		slower := (req.Enabled != nil && !*req.Enabled) || (interval != nil && *interval > current) ||
			(req.Adaptive != nil && *req.Adaptive) || (req.Important != nil && !*req.Important)
		if others > 0 && slower {
			problem(w, http.StatusConflict, "shared schedule",
				"other clients are registered to this page: only an admin may disable it, crawl it less often or take its mark off")
			return
		}
	}
	adaptive := req.Adaptive
	if interval != nil && adaptive == nil {
		f := false
		adaptive = &f // an explicit interval is kept
	}
	tag, err := s.DB.Exec(r.Context(), `UPDATE page_schedule SET enabled = COALESCE($2, enabled),
		interval_seconds = COALESCE($3, interval_seconds), adaptive = COALESCE($5, adaptive),
		important = COALESCE($6, important)
		WHERE page_ref = $1 OR page_id::text = $4`,
		ref, req.Enabled, interval, strings.TrimPrefix(ref, "id:"), adaptive, req.Important)
	if err != nil {
		serverError(w, err)
		return
	}
	if tag.RowsAffected() == 0 {
		problem(w, http.StatusNotFound, "not registered", "page is not registered")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// deletePage unregisters the caller; ?purge=true (admin) erases the page's
// data and suppresses it.
func (s *Server) deletePage(w http.ResponseWriter, r *http.Request) {
	ref, err := task.NormalizeRef(chi.URLParam(r, "page"))
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid page", err.Error())
		return
	}
	c := clientFrom(r.Context())
	purge := boolParam(r, "purge")
	if purge && !c.Has(ScopeAdmin) {
		problem(w, http.StatusForbidden, "forbidden", "purge requires the admin scope")
		return
	}
	if _, err := s.DB.Exec(r.Context(), `DELETE FROM page_registrations WHERE api_client_id = $1 AND page_ref = $2`, c.ID, ref); err != nil {
		serverError(w, err)
		return
	}
	// Disable the schedule once nobody is registered.
	if _, err := s.DB.Exec(r.Context(), `UPDATE page_schedule SET enabled = false WHERE page_ref = $1
		AND NOT EXISTS (SELECT 1 FROM page_registrations WHERE page_ref = $1)`, ref); err != nil {
		serverError(w, err)
		return
	}
	if purge {
		id, ok := s.Dispatch.ResolvePageID(r.Context(), ref)
		if !ok {
			problem(w, http.StatusNotFound, "unknown page", "page id unknown")
			return
		}
		er, err := s.insertErasure(r.Context(), c, "page", nil, id, map[string]any{"page": ref})
		if err != nil {
			serverError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, er)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) pageSnapshots(w http.ResponseWriter, r *http.Request) {
	id, _, ok := s.resolvePage(w, r)
	if !ok {
		return
	}
	rows, err := s.ReadDB.Query(r.Context(), `SELECT captured_at, name, followers_count, likes_count, verified
		FROM page_snapshots WHERE page_id = $1 ORDER BY captured_at DESC LIMIT $2`, id, limitParam(r))
	if err != nil {
		serverError(w, err)
		return
	}
	type snap struct {
		CapturedAt time.Time `json:"captured_at"`
		Name       *string   `json:"name,omitempty"`
		Followers  *int64    `json:"followers_count,omitempty"`
		Likes      *int64    `json:"likes_count,omitempty"`
		Verified   *bool     `json:"verified,omitempty"`
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (snap, error) {
		var s snap
		return s, row.Scan(&s.CapturedAt, &s.Name, &s.Followers, &s.Likes, &s.Verified)
	})
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"snapshots": out})
}
