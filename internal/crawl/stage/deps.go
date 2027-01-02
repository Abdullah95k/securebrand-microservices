// Package stage implements the crawl stages (page timeline, post comments,
// reply threads) and the worker that runs them from Kafka.
package stage

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/shadow"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/graphql"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Deps are the collaborators every stage uses.
type Deps struct {
	Cfg         *config.Config
	Pool        *session.Pool
	Proxies     *proxy.Pool
	Loader      *session.Loader
	GQL         *graphql.Client
	Emit        *emit.Emitter
	Producer    *kafka.Producer
	Jobs        *jobs.Tracker
	Ckpt        *checkpoint.Store
	DB          *pgxpool.Pool // crawl_cursors; nil disables watermarks
	Suppression *gdpr.Suppression
	// Shadow runs candidate parsers on a sample of responses; nil = none.
	Shadow *shadow.Set
	Now    func() time.Time

	less lessCache
}

// profileFresh reports a page whose profile was read within
// crawler.profile_refresh (set on scheduled runs by the dispatcher).
func (d *Deps) profileFresh(sc *taskv1.PageScope) bool {
	if sc.PageId == 0 || sc.ProfileSeenAt == nil || d.Cfg == nil || d.Cfg.Crawler.ProfileRefresh <= 0 {
		return false
	}
	return d.now().Sub(sc.ProfileSeenAt.AsTime()) < d.Cfg.Crawler.ProfileRefresh
}

// pagePlan decides whether the page task t loads the page's HTML and
// whether it reads the profile from it.
//   - The HTML must load when the identity has no tokens yet, or the page
//     id is still unknown (the HTML resolves it).
//   - The profile is read on the first segment while the timeline has not
//     started (a retry after progress doesn't reload it), unless it is
//     fresh (profile_skips).
//
// The load itself goes through the exit's page-load gate (Loader.Load):
// when the exit can't load a page now, a profile-only read is deferred
// and a load the task needs waits (pageLoadPaced).
func (d *Deps) pagePlan(t *taskv1.Task, sc *taskv1.PageScope, st *checkpoint.State, id *session.Identity, c map[string]int64) (load, profile bool) {
	profile = t.Seq == 0 && st.Cursor == "" && st.Pages == 0
	if profile && d.profileFresh(sc) {
		c["profile_skips"]++
		profile = false
	}
	load = profile || !id.Bootstrapped() || sc.PageId == 0
	return load, profile || sc.PageId == 0
}

// pacedRetry retries a task whose identity had to load a page while its
// exit paces page loads (30s), or backs off after a walled one (5m): a
// wait, not a stall.
func pacedRetry(t *taskv1.Task, cursor string, err error, c map[string]int64) Outcome {
	delay := "30s"
	if errors.Is(err, session.ErrExitPaused) {
		delay = "5m"
	}
	o := retry(t, cursor, delay, err.Error(), c)
	o.Waiting = true
	return o
}

func (d *Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now().UTC()
}

// Result of one stage run.
type Result int

const (
	// Done: the task finished.
	Done Result = iota
	// Continue: the task yielded; Next continues the same stream.
	Continue
	// Retry: transient failure; Next is the same task to retry later.
	Retry
	// Fail: permanent failure; the task goes to the DLQ.
	Fail
	// Leave: the crawler stops and the task has done nothing yet; it keeps
	// its place in its topic for the next one.
	Leave
	// Busy: another run reads the task's stream; the task comes back later.
	Busy
)

// Outcome is what a stage returns to the worker.
type Outcome struct {
	Result   Result
	Next     *taskv1.Task
	Delay    string // retry topic: "30s" | "5m" | "1h"
	Reason   string
	Counters map[string]int64
	// FollowUps are new streams to start once this task released its lease
	// (for example a full comment pass after an incremental one).
	FollowUps []*taskv1.Task
	// Waiting marks a retry the task did not cause (every proxy exit is
	// cooling down): it does not count toward the task's stalls.
	Waiting bool
}

func done(c map[string]int64) Outcome { return Outcome{Result: Done, Counters: c} }

func retry(t *taskv1.Task, cursor, delay, reason string, c map[string]int64) Outcome {
	return Outcome{Result: Retry, Next: task.Retry(t, cursor), Delay: delay, Reason: reason, Counters: c}
}

// noIdentity retries a task that got no identity. When every exit of its
// tiers is cooling down behind its breaker (2m, doubling up to 30m), the
// task waits 5 minutes; when the exits only pace their page loads (a new
// identity starts with one) and it has waited crawler.session_wait for them,
// 30 seconds. Neither wait is held against the task: short retries would
// dead-letter it before the exits come back. A task whose wait ended because
// the crawler stops, or lost its partition, stays where it is.
func noIdentity(t *taskv1.Task, err error, c map[string]int64) Outcome {
	var o Outcome
	switch {
	case errors.Is(err, context.Canceled):
		return Outcome{Result: Leave, Counters: c}
	case errors.Is(err, errStreamTaken):
		return Outcome{Result: Busy, Counters: c}
	case errors.Is(err, proxy.ErrTierOpen):
		o = retry(t, "", "5m", "no identity: "+err.Error(), c)
	case errors.Is(err, proxy.ErrExitsPaced):
		o = retry(t, "", "30s", "no identity: "+err.Error(), c)
	default:
		return retry(t, "", "30s", "no identity: "+err.Error(), c)
	}
	o.Waiting = true
	return o
}

// Stage runs one task kind.
type Stage interface {
	Run(ctx context.Context, t *taskv1.Task) Outcome
}

// identity acquires an identity for a query class, on the tier tierFor
// picks. On-demand work is the first in line for one, then, with
// crawler.new_posts, what waits before the rest of p1 (task.GoesFirst).
// The task waits for one where it is (crawler.session_wait), without its
// lease, unless the crawler stops.
func (d *Deps) identity(ctx context.Context, class string, t *taskv1.Task) (*session.Identity, error) {
	tier := d.tierFor(class, t.Stalls)
	pool := d.Pool.For(class)
	acquire, line := pool.Acquire, topics.LaneName(t.Lane)
	switch {
	case t.Lane == taskv1.Lane_LANE_P0:
		acquire = pool.AcquireOnDemand
	case task.GoesFirst(t, d.Cfg.Crawler.NewPosts, d.now()):
		acquire, line = pool.AcquireFirst, "new"
	}
	lease := holdOf(ctx)
	lease.drop(ctx)
	wait, stop := kafka.UntilDrain(ctx)
	defer stop()
	asked := time.Now()
	id, err := acquire(wait, tier)
	got := "yes"
	if err != nil {
		got = "no"
	}
	metrics.SessionWait.WithLabelValues(stageNames[t.Kind], line, got).Observe(time.Since(asked).Seconds())
	if err != nil {
		return nil, err
	}
	if err := lease.retake(ctx); err != nil {
		d.Pool.Release(id)
		return nil, err
	}
	return id, nil
}

// giveBack returns the session a run has read with, and lets its stream go
// first: the next in line can want the same stream, and would find it taken.
func (d *Deps) giveBack(ctx context.Context, id *session.Identity) {
	holdOf(ctx).drop(ctx)
	d.Pool.Release(id)
}

// overtaken ends a task that lost its reason while it waited for its
// identity: its page was erased, or its job cancelled.
func (d *Deps) overtaken(ctx context.Context, t *taskv1.Task) *Outcome {
	var o Outcome
	switch {
	case d.pageErased(scopePage(t)):
		o = done(map[string]int64{"pages_suppressed": 1})
	case d.Jobs.Cancelled(ctx, t.JobId):
		o = done(map[string]int64{"cancelled": 1})
	default:
		return nil
	}
	return &o
}

// topic is the topic t waits in (task.Topic).
func (d *Deps) topic(t *taskv1.Task) string {
	if d.Cfg == nil {
		return topics.Task(t.Kind, t.Lane)
	}
	return task.Topic(t, d.Cfg.Crawler.NewPosts, d.now())
}

// tierFor picks the tier for a task's next attempt: cheapest first,
// escalating one tier per stall (a retry without progress that the task
// caused: blocks, walls, errors), and skipping tiers whose exits are all
// cooling down. Waits for exits are not stalls, so a task waiting for its
// tier's exits stays on that tier instead of moving to a dearer one.
func (d *Deps) tierFor(class string, stalls uint32) string {
	tiers := d.Proxies.TiersFor(class)
	from := min(int(stalls), len(tiers)-1)
	for _, t := range tiers[from:] {
		if d.Proxies.Available(t) {
			return t
		}
	}
	return tiers[from]
}

// ensureBootstrapped loads a page on an identity without tokens to obtain
// them (session.ErrPaced when its exit can't load a page now). A page load
// sent counts in c (requests, page_loads, wire_bytes).
func (d *Deps) ensureBootstrapped(ctx context.Context, id *session.Identity, pageID int64, lane taskv1.Lane, c map[string]int64) (*session.PageLoad, error) {
	if id.Bootstrapped() {
		return nil, nil
	}
	u, _ := id.Base.Parse("/" + strconv.FormatInt(pageID, 10))
	pl, err := d.Loader.Bootstrap(ctx, id, u.String())
	if !errors.Is(err, session.ErrPaced) { // nothing was sent
		d.observeLoad(pl, err, lane)
		countPageLoad(c, pl, err)
		if pl != nil {
			c["wire_bytes"] += pl.Bytes
		}
	}
	return pl, err
}

// countPageLoad counts a page load sent: requests and page_loads, and
// page_loads_failed when it paused its exit's page loads (walled, blocked
// or unanswered: fb.proxy.page_loads.backoff), which the pilot report
// charges against the IPs' capacity.
func countPageLoad(c map[string]int64, pl *session.PageLoad, err error) {
	c["requests"]++
	c["page_loads"]++
	if err != nil || (pl != nil && pl.Class.Blocking()) {
		c["page_loads_failed"]++
	}
}

// observeLoad reports an HTML page load to the traffic budget and AIMD;
// page loads go through the proxies like GraphQL requests.
func (d *Deps) observeLoad(pl *session.PageLoad, err error, lane taskv1.Lane) {
	if d.GQL == nil || d.GQL.Outcomes == nil {
		return
	}
	switch {
	case pl != nil:
		d.GQL.Outcomes.Observe(pl.Class, topics.LaneName(lane), pl.Bytes, false)
	case err != nil:
		d.GQL.Outcomes.Observe(detect.Transport, topics.LaneName(lane), 0, false)
	}
}

// classOutcome maps a non-OK response class to an outcome for task t.
// cursor is the resume point to retry from.
func classOutcome(t *taskv1.Task, cls detect.Class, reason, cursor string, c map[string]int64) Outcome {
	if c == nil {
		c = map[string]int64{}
	}
	switch cls {
	case detect.RateLimited, detect.Checkpoint, detect.LoginWall:
		c["blocked"]++
	case detect.Transport:
		c["transport_errors"]++
	case detect.SoftError:
		c["soft_errors"]++
	case detect.RegistryStale, detect.SchemaDrift:
		c["drift"]++
	}
	switch cls {
	case detect.RateLimited, detect.Transport, detect.Checkpoint, detect.LoginWall:
		return retry(t, cursor, "30s", cls.String()+": "+reason, c)
	case detect.SoftError:
		return retry(t, cursor, "30s", "soft: "+reason, c)
	case detect.RegistryStale, detect.SchemaDrift:
		// Needs a registry or parser update; wait longer.
		return retry(t, cursor, "5m", cls.String()+": "+reason, c)
	default:
		return retry(t, cursor, "30s", cls.String()+": "+reason, c)
	}
}

// spawn registers child tasks with the job and produces them.
func (d *Deps) spawn(ctx context.Context, children ...*taskv1.Task) error {
	if len(children) == 0 {
		return nil
	}
	ids := make([]string, len(children))
	recs := make([]*kgo.Record, 0, len(children))
	for i, c := range children {
		ids[i] = c.TaskId
		rec, err := d.Producer.Record(d.topic(c), task.ScopeKey(c), c)
		if err != nil {
			return err
		}
		recs = append(recs, rec)
	}
	if err := d.Jobs.Spawn(ctx, children[0].JobId, ids...); err != nil {
		return fmt.Errorf("stage: spawn: %w", err)
	}
	return d.Producer.ProduceSync(ctx, recs...)
}

// postFiles is media for a post of a timeline: the files of one older than
// crawler.files_max_post_age are published without a download task.
func (d *Deps) postFiles(ctx context.Context, b *kafka.Batch, t *taskv1.Task, src emit.Source, pb parse.PostBundle) (int64, error) {
	if kind := pb.FileKind(); kind != "" {
		file := "no"
		if pb.HasFile() {
			file = "yes"
		}
		metrics.PostFiles.WithLabelValues(kind, file).Inc()
	}
	include := t.Limits.GetIncludeMedia()
	if most := d.Cfg.Crawler.FilesMaxPostAge; include && most > 0 && pb.HasFile() && d.now().Sub(pb.Post.CreatedAt.AsTime()) > most {
		include = false
		metrics.LeftOut.WithLabelValues("files_old_posts").Inc()
	}
	return d.queueMedia(ctx, b, t, src, pb.Media, include)
}

// media publishes media metadata and download tasks per the job's policy.
func (d *Deps) media(ctx context.Context, b *kafka.Batch, t *taskv1.Task, src emit.Source, ms []*fbv1.Media, comment bool) (int64, error) {
	include := t.Limits.GetIncludeMedia()
	if comment {
		include = t.Limits.GetIncludeCommentMedia()
	}
	return d.queueMedia(ctx, b, t, src, ms, include)
}

func (d *Deps) queueMedia(ctx context.Context, b *kafka.Batch, t *taskv1.Task, src emit.Source, ms []*fbv1.Media, include bool) (int64, error) {
	var queued int64
	// Group video variants so the policy can pick one.
	hasHD := map[string]bool{}
	for _, m := range ms {
		if m.Variant == "hd" {
			hasHD[m.FbMediaId] = true
		}
	}
	for _, m := range ms {
		if err := d.Emit.Media(ctx, b, src, m); err != nil {
			return queued, err
		}
		if !include || !wanted(m, t.Limits.GetVideoPolicy(), hasHD[m.FbMediaId]) {
			continue
		}
		mt := task.NewMedia(t.JobId, m)
		rec, err := d.Producer.Record(topics.TaskMedia, m.MediaId, mt)
		if err != nil {
			return queued, err
		}
		b.Add(ctx, rec)
		queued++
	}
	return queued, nil
}

// authorPictures queues the profile pictures of the authors of one page
// of comments and replies (D-097, privacy.download_author_avatars): each
// picture once, from the link the comment carries (no request to Facebook;
// the media downloader fetches it from the CDN). A picture already known
// (its media row exists and didn't fail) is skipped, so it is downloaded
// again only when it changes, which gives it a new ID. Authors whose
// comment was redacted (erased) or pseudonymised (no link) are left out.
// Only counts are recorded.
func (d *Deps) authorPictures(ctx context.Context, b *kafka.Batch, t *taskv1.Task, src emit.Source, cs []parse.CommentBundle) (int64, error) {
	if d.Cfg == nil || !d.Cfg.Privacy.DownloadAuthorAvatars {
		return 0, nil
	}
	var pics []*fbv1.Media
	seen := map[string]bool{}
	for _, cb := range cs {
		cm := cb.Comment
		if cm.Redacted || cm.Status == fbv1.CommentStatus_COMMENT_STATUS_DELETED {
			continue
		}
		m := parse.AuthorPicture(cm.GetAuthor())
		if m == nil || seen[m.MediaId] {
			continue
		}
		if s := d.Emit.Suppression; s.AuthorSuppressed(m.AuthorKey) || s.PageSuppressed(m.PageId) {
			continue
		}
		seen[m.MediaId] = true
		pics = append(pics, m)
	}
	if len(pics) == 0 {
		return 0, nil
	}
	known := map[string]bool{}
	if d.DB != nil {
		ids := make([]string, len(pics))
		for i, m := range pics {
			ids[i] = m.MediaId
		}
		rows, err := d.DB.Query(ctx, `SELECT media_id::text FROM media WHERE media_id = ANY($1::uuid[])
			AND status NOT IN ('failed', 'source_expired')`, ids)
		if err != nil {
			return 0, err
		}
		have, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return 0, err
		}
		for _, id := range have {
			known[id] = true
		}
	}
	var queued int64
	for _, m := range pics {
		if known[m.MediaId] {
			metrics.AuthorPictures.WithLabelValues("known").Inc()
			continue
		}
		if err := d.Emit.Media(ctx, b, src, m); err != nil {
			return queued, err
		}
		rec, err := d.Producer.Record(topics.TaskMedia, m.MediaId, task.NewMedia(t.JobId, m))
		if err != nil {
			return queued, err
		}
		b.Add(ctx, rec)
		queued++
		metrics.AuthorPictures.WithLabelValues("queued").Inc()
	}
	return queued, nil
}

func wanted(m *fbv1.Media, vp taskv1.VideoPolicy, hasHD bool) bool {
	switch m.Kind {
	case fbv1.MediaKind_MEDIA_KIND_VIDEO, fbv1.MediaKind_MEDIA_KIND_REEL, fbv1.MediaKind_MEDIA_KIND_COMMENT_VIDEO:
		switch vp {
		case taskv1.VideoPolicy_VIDEO_POLICY_HD:
			return m.Variant == "hd" || (m.Variant == "sd" && !hasHD)
		case taskv1.VideoPolicy_VIDEO_POLICY_SD, taskv1.VideoPolicy_VIDEO_POLICY_UNSPECIFIED:
			return m.Variant == "sd"
		default:
			return false
		}
	case fbv1.MediaKind_MEDIA_KIND_THUMBNAIL:
		return vp != taskv1.VideoPolicy_VIDEO_POLICY_NONE
	default:
		return true
	}
}

// pageWatermark returns the newest post time stored for a page.
func (d *Deps) pageWatermark(ctx context.Context, pageID int64) (time.Time, bool, error) {
	if d.DB == nil || pageID == 0 {
		return time.Time{}, false, nil
	}
	var ts *time.Time
	err := d.DB.QueryRow(ctx, `SELECT newest_seen_at FROM crawl_cursors
		WHERE scope_type = 'page_timeline' AND scope_id = $1 AND ordering = 'default'`, pageID).Scan(&ts)
	if errors.Is(err, pgx.ErrNoRows) || ts == nil {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return *ts, true, nil
}

// savePageWatermark records the end of a timeline pass, and that the page was
// read then unless the pass brought nothing (read false: blocked throughout).
func (d *Deps) savePageWatermark(ctx context.Context, pageID int64, newest, oldest time.Time, state, reason string, full, read bool) error {
	if d.DB == nil || pageID == 0 {
		return nil
	}
	var nw, ol *time.Time
	if !newest.IsZero() {
		nw = &newest
	}
	if !oldest.IsZero() {
		ol = &oldest
	}
	_, err := d.DB.Exec(ctx, `
		INSERT INTO crawl_cursors (scope_type, scope_id, ordering, newest_seen_at, oldest_seen_at, state,
			truncated_reason, last_full_at, last_incremental_at, updated_at)
		VALUES ('page_timeline', $1, 'default', $2, $3, $4, NULLIF($5, ''),
			CASE WHEN $6 AND $7 THEN now() END, CASE WHEN NOT $6 AND $7 THEN now() END, now())
		ON CONFLICT (scope_type, scope_id, ordering) DO UPDATE SET
			newest_seen_at = GREATEST(crawl_cursors.newest_seen_at, EXCLUDED.newest_seen_at),
			oldest_seen_at = LEAST(crawl_cursors.oldest_seen_at, EXCLUDED.oldest_seen_at),
			state = EXCLUDED.state, truncated_reason = EXCLUDED.truncated_reason,
			last_full_at = COALESCE(EXCLUDED.last_full_at, crawl_cursors.last_full_at),
			last_incremental_at = COALESCE(EXCLUDED.last_incremental_at, crawl_cursors.last_incremental_at),
			updated_at = now()`, pageID, nw, ol, state, reason, full, read)
	return err
}

// pageErased reports whether a page is no longer crawled: an erased
// account's (D-098) or a page erased before D-098.
func (d *Deps) pageErased(id int64) bool {
	if d.Emit != nil && d.Emit.Suppression != nil {
		return d.Emit.PageErased(id)
	}
	return d.Suppression.PageSuppressed(id)
}
