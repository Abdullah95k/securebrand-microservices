package stage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/graphql"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// confirmUnavailable is how many attempts a page load that names nothing
// takes before the page is marked unavailable: on a later attempt the task
// usually runs on another identity and exit.
const confirmUnavailable = 3

// PageStage loads the page profile and paginates the timeline. It emits
// posts, metrics and media, and spawns one comments task per post whose
// comments need (re)collecting.
type PageStage struct{ D *Deps }

// refreshHorizon: in incremental mode posts younger than this are always
// re-read so their counts stay fresh.
const refreshHorizon = 72 * time.Hour

// knownStop is how many posts in a row a short look must already know to end.
// An answer holds about three posts.
const knownStop = 2

// looksApart reports whether the scheduled checks of t's page look back only
// every crawler.full_look_every.
func (d *Deps) looksApart(t *taskv1.Task) bool {
	return d.Cfg.Crawler.FullLookEvery > 0 && !t.Hot && t.Lane == taskv1.Lane_LANE_P1
}

// shortLook reports whether a scheduled check of the page only looks for new
// posts, because one that read the timeline back to refreshHorizon ended less
// than crawler.full_look_every ago. Checks don't come on the minute, so one
// that comes up to an eighth of it early goes back too. Hot pages' always do.
func (d *Deps) shortLook(ctx context.Context, t *taskv1.Task, page int64, now time.Time) bool {
	if !d.looksApart(t) {
		return false
	}
	every := d.Cfg.Crawler.FullLookEvery
	last := d.Ckpt.LookedBack(ctx, page)
	return !last.IsZero() && now.Sub(last) < every-every/8
}

// lookEnded records that a check's look at the page's timeline ended.
func (d *Deps) lookEnded(ctx context.Context, t *taskv1.Task, page int64, short bool) {
	if t.Lane != taskv1.Lane_LANE_P1 {
		return
	}
	if short {
		metrics.TimelineLooks.WithLabelValues("short").Inc()
		return
	}
	metrics.TimelineLooks.WithLabelValues("full").Inc()
	if d.Cfg.Crawler.FullLookEvery <= 0 {
		return
	}
	if err := d.Ckpt.SetLookedBack(ctx, page, d.now()); err != nil {
		slog.Warn("page: its look back was not recorded; the next check goes back again", "job", t.JobId, "err", err)
	}
}

func (s *PageStage) Run(ctx context.Context, t *taskv1.Task) Outcome {
	d := s.D
	sc := t.GetPage()
	c := map[string]int64{}
	if sc == nil {
		return Outcome{Result: Fail, Reason: "page task without page scope"}
	}
	if len(sc.CountsOf) > 0 {
		return d.lateCounts(ctx, t, sc)
	}
	id, err := d.identity(ctx, "timeline", t)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.giveBack(ctx, id)
	started := time.Now() // yield_after counts from here, not from the wait for the identity
	if o := d.overtaken(ctx, t); o != nil {
		return *o
	}

	st, _, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	if err != nil {
		return retry(t, "", "30s", "checkpoint: "+err.Error(), c)
	}
	st.Resume(c)
	if st.Cursor == "" {
		st.Cursor = t.Cursor
		st.PostsSeen = sc.PostsSeen
		st.ConsecutiveOld = sc.ConsecutiveOld
		if sc.NewestSeenAt != nil {
			st.NewestSeenUnix = sc.NewestSeenAt.AsTime().Unix()
		}
	}

	// Page HTML: profile + resolve + bootstrap (pagePlan). Page loads are
	// what Facebook walls for logged-out sessions that view many pages,
	// GraphQL is not, so they go through the exit's page-load gate.
	load, profile := d.pagePlan(t, sc, &st, id, c)
	if load {
		url := sc.Url
		if url == "" {
			ref := sc.PageRef
			if sc.PageId != 0 {
				ref = "id:" + strconv.FormatInt(sc.PageId, 10)
			}
			u, _ := id.Base.Parse(task.RefPath(ref))
			url = u.String()
		}
		pl, err := d.Loader.Load(ctx, id, url)
		if errors.Is(err, session.ErrPaced) {
			// The exit can't load a page now (nothing was sent).
			if !id.Bootstrapped() || sc.PageId == 0 {
				return pacedRetry(t, st.Cursor, err, c)
			}
			c["profile_deferred"]++ // only the profile needed it
			goto timeline
		}
		d.observeLoad(pl, err, t.Lane)
		countPageLoad(c, pl, err)
		if err != nil {
			c["transport_errors"]++
			return retry(t, st.Cursor, "30s", "page load: "+err.Error(), c)
		}
		c["wire_bytes"] += pl.Bytes
		switch pl.Class {
		case detect.OK:
		case detect.ContentUnavailable:
			if pl.NamesNothing && t.Attempt+1 < confirmUnavailable {
				// One load that names nothing may be this exit's country or a
				// degraded response: confirm it on later attempts first.
				return retry(t, st.Cursor, "30s", pl.Reason, c)
			}
			if t.Seq == 0 {
				_ = d.emitUnavailable(ctx, t, sc)
			}
			c["pages_unavailable"]++
			out := done(c)
			out.FollowUps = d.pageGone(ctx, t, sc.PageId)
			return out
		default:
			return classOutcome(t, pl.Class, pl.Reason, st.Cursor, c)
		}
		if profile {
			page, rep := parse.Page(pl.HTML, sc.PageId, 0)
			for _, f := range rep.Optional {
				metrics.ParseMissingField.WithLabelValues("page_html", f).Inc()
			}
			if !rep.OK() || page == nil {
				metrics.ParseTotal.WithLabelValues("page_html", "1", "drift").Inc()
				return classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), "", c)
			}
			metrics.ParseTotal.WithLabelValues("page_html", "1", "ok").Inc()
			metrics.PageKinds.WithLabelValues("crawl", page.Kind, rep.KindSignal).Inc()
			if d.pageErased(page.PageId) {
				c["pages_suppressed"]++
				return done(c)
			}
			sc.PageId = page.PageId
			page.RequestedRef = sc.PageRef
			b := d.Producer.NewBatch()
			psrc := emit.Source{JobID: t.JobId, Query: "page_html", ParserVersion: parse.PageVersion, Mode: t.Mode}
			if err := d.Emit.Page(ctx, b, psrc, page); err != nil {
				return retry(t, "", "30s", err.Error(), c)
			}
			// A monitored page's profile picture and cover go to analysis
			// (D-061): pages only, never people's profiles; a picture
			// already handed over isn't downloaded again.
			if page.Kind == "page" {
				n, err := d.media(ctx, b, t, psrc, parse.PageImages(page), false)
				if err != nil {
					return retry(t, "", "30s", err.Error(), c)
				}
				c["media_queued"] += n
			}
			if err := b.Wait(ctx); err != nil {
				return retry(t, "", "30s", "produce: "+err.Error(), c)
			}
			c["pages"]++
		}
	}
timeline:
	if sc.PageId == 0 {
		return Outcome{Result: Fail, Reason: "page id unresolved", Counters: c}
	}
	if d.pageErased(sc.PageId) {
		c["pages_suppressed"]++
		return done(c)
	}

	now := d.now()
	cutoff := task.MaxAgeCutoff(t.Limits, now)
	mode := t.Mode
	var stopBefore time.Time // incremental boundary
	var known time.Time      // the newest post known, for a check that ends there (shortLook)
	if mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		wm := sc.Watermark.AsTime()
		if sc.Watermark == nil {
			w, ok, err := d.pageWatermark(ctx, sc.PageId)
			if err != nil {
				return retry(t, st.Cursor, "30s", "watermark: "+err.Error(), c)
			}
			if !ok {
				mode = fbv1.CrawlMode_CRAWL_MODE_FULL // never crawled: full pass
			} else {
				wm = w.Add(-d.Cfg.Scheduler.IncrementalOverlap)
				sc.Watermark = timestamppb.New(wm)
			}
		}
		if mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
			stopBefore = wm
			if h := now.Add(-refreshHorizon); h.Before(stopBefore) {
				stopBefore = h
			}
			if d.shortLook(ctx, t, sc.PageId, now) {
				known = wm.Add(d.Cfg.Scheduler.IncrementalOverlap)
			}
		}
	}

	stopOld := int32(d.Cfg.Crawler.ConsecutiveOldStop)
	short := !known.IsZero()
	if short {
		stopOld = min(stopOld, knownStop)
	}
	q, _ := d.GQL.Registry.Get("timeline")
	src := emit.Source{JobID: t.JobId, Query: "timeline", DocID: q.DocID, ParserVersion: parse.TimelineVersion, Mode: mode}
	var oldest time.Time
	finished, capped, truncated := false, false, ""

	for !finished {
		if kafka.IsDraining(ctx) || st.Pages >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			break
		}
		if d.Jobs.Cancelled(ctx, t.JobId) {
			return done(map[string]int64{"cancelled": 1})
		}
		asked := d.now()
		tl, walled, stop := d.timelinePage(ctx, t, id, sc.PageId, &st, c)
		if walled {
			truncated = "login_wall"
			break
		}
		if stop != nil {
			return *stop
		}
		if tl.NodeNull && st.Pages == 0 && st.Cursor == "" {
			_ = d.emitUnavailable(ctx, t, sc)
			c["pages_unavailable"]++
			out := done(c)
			out.FollowUps = d.pageGone(ctx, t, sc.PageId)
			return out
		}
		if tl.NoFeed {
			// The page id names something without a timeline (a new-style
			// page's older Page object): this page's problem, so not drift,
			// which would count against the query's breaker.
			metrics.ParseTotal.WithLabelValues("timeline", "1", "no_feed").Inc()
			c["pages_no_feed"]++
			return done(c)
		}

		if err := d.saw(ctx, t, asked, tl.Posts); err != nil {
			return retry(t, st.Cursor, "30s", "checkpoint: "+err.Error(), c)
		}
		cn := d.captions(ctx, id, tl.Posts)
		c["captions_fetched"] += cn.fetched
		c["captions_none"] += cn.none
		b := d.Producer.NewBatch()
		var children []*taskv1.Task
		var empty []int64     // posts Facebook counts no comment on
		read := len(tl.Posts) // fewer when the job's cap stops the scan
		for i, pb := range tl.Posts {
			p := pb.Post
			created := p.CreatedAt.AsTime()
			pinned := p.IsPinned != nil && *p.IsPinned
			if !cutoff.IsZero() && created.Before(cutoff) || !stopBefore.IsZero() && created.Before(stopBefore) {
				if !pinned {
					st.ConsecutiveOld++
				}
				continue
			}
			if !short || created.After(known) {
				st.ConsecutiveOld = 0
			} else if !pinned {
				st.ConsecutiveOld++ // its counts came with the answer all the same
			}
			if t.Limits.GetMaxPosts() > 0 && st.PostsSeen >= t.Limits.MaxPosts {
				finished, capped, read = true, true, i
				break
			}
			st.PostsSeen++
			if u := created.Unix(); u > st.NewestSeenUnix {
				st.NewestSeenUnix = u
			}
			if oldest.IsZero() || created.Before(oldest) {
				oldest = created
			}
			if err := d.Emit.Post(ctx, b, src, p); err != nil {
				return retry(t, st.Cursor, "30s", err.Error(), c)
			}
			n, err := d.media(ctx, b, t, src, pb.Media, false)
			if err != nil {
				return retry(t, st.Cursor, "30s", err.Error(), c)
			}
			c["posts"]++
			c["media_queued"] += n
			if child, state := s.commentsTask(ctx, t, mode, p, short); child != nil {
				// Not again when this job already collected the post (a
				// refresh riding on the job), nor while a task that would
				// read it waits for its turn.
				if collected, _ := d.Jobs.SetPost(ctx, t.JobId, p.PostId, created.Unix(), p.GetCommentCount(), jobs.PostPending); !collected {
					switch job := d.joinWaiting(ctx, child, "check"); job {
					case "":
						children = append(children, child)
					case t.JobId: // the refresh: this job still counts on it
					default:
						_, _ = d.Jobs.SetPost(ctx, t.JobId, p.PostId, created.Unix(), p.GetCommentCount(), jobs.PostSkipped)
					}
				}
			} else {
				if collected, _ := d.Jobs.SetPost(ctx, t.JobId, p.PostId, created.Unix(), p.GetCommentCount(), state); !collected && state == jobs.PostComplete {
					empty = append(empty, p.PostId)
				}
			}
		}
		if err := b.Wait(ctx); err != nil {
			return retry(t, st.Cursor, "30s", "produce: "+err.Error(), c)
		}
		if err := d.spawn(ctx, children...); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		d.readBegan(ctx, t, asked, empty...)
		if d.Cfg.Contract.PublishesCoverage() {
			d.looked(ctx, t, tl.Posts[:read], !capped && (!tl.PageInfo.HasNext || tl.PageInfo.EndCursor == ""))
		}
		st.Pages++
		if st.ConsecutiveOld >= stopOld || !tl.PageInfo.HasNext || tl.PageInfo.EndCursor == "" {
			finished = true
		} else {
			st.Cursor = tl.PageInfo.EndCursor
		}
		st.Walls, st.WallCursor = 0, ""
		if err := d.saveCkpt(ctx, t, st, c); err != nil {
			slog.Warn("page: checkpoint save failed", "err", err)
		}
	}
	c["pages_fetched"] += int64(st.Pages)

	if finished || truncated != "" {
		c[jobs.TimelinesFinished]++
		state := "complete"
		if truncated != "" {
			state = "truncated"
			c["timelines_truncated"]++
		}
		if capped {
			c["timelines_capped"]++
		}
		if err := d.savePageWatermark(ctx, sc.PageId, passNewest(st, mode, truncated != ""), oldest, state, truncated,
			mode == fbv1.CrawlMode_CRAWL_MODE_FULL, brought(t, st)); err != nil {
			return retry(t, st.Cursor, "30s", "watermark: "+err.Error(), c)
		}
		if finished && !stopBefore.IsZero() {
			d.lookEnded(ctx, t, sc.PageId, short)
		}
		out := done(c)
		out.FollowUps = d.timelineEnd(ctx, t, sc.PageId, stopBefore, finished && !capped && !stopBefore.IsZero() && !short)
		return out
	}
	// Yield: continue the stream in a new segment.
	next := task.Continuation(t, st.Cursor)
	ns := next.GetPage()
	ns.PageId, ns.PostsSeen, ns.ConsecutiveOld, ns.Watermark = sc.PageId, st.PostsSeen, st.ConsecutiveOld, sc.Watermark
	if st.NewestSeenUnix > 0 {
		ns.NewestSeenAt = timestamppb.New(time.Unix(st.NewestSeenUnix, 0))
	}
	next.Mode = mode
	metrics.TaskYields.WithLabelValues("page").Inc()
	return Outcome{Result: Continue, Next: next, Counters: c}
}

// timelinePage requests the page of the timeline at st.Cursor and parses it.
// walled: a second identity hit the login wall there, so the timeline ends
// here for logged-out visitors. stop, when set, ends this run of the task.
func (d *Deps) timelinePage(ctx context.Context, t *taskv1.Task, id *session.Identity, pageID int64, st *checkpoint.State, c map[string]int64) (tl parse.TimelineResult, walled bool, stop *Outcome) {
	end := func(o Outcome) (parse.TimelineResult, bool, *Outcome) { return tl, false, &o }
	vars := map[string]any{"page_id": strconv.FormatInt(pageID, 10), "count": d.Cfg.Crawler.TimelinePageSize}
	if st.Cursor != "" {
		vars["cursor"] = st.Cursor
	}
	resp, err := d.GQL.Do(ctx, id, graphql.Request{Query: "timeline", Vars: vars, PageID: pageID,
		Fast: t.Lane == taskv1.Lane_LANE_P0, Lane: topics.LaneName(t.Lane), Referer: id.Base.String()})
	c["requests"]++
	if err != nil {
		c["transport_errors"]++
		return end(retry(t, st.Cursor, "30s", err.Error(), c))
	}
	c["wire_bytes"] += resp.BytesIn + resp.BytesOut
	if resp.Class == detect.LoginWall {
		if wallTruncates(st, st.Cursor) {
			metrics.TimelineTruncated.WithLabelValues("login_wall").Inc()
			return tl, true, nil
		}
		_ = d.saveCkpt(ctx, t, *st, c)
	}
	if resp.Class != detect.OK {
		return end(classOutcome(t, resp.Class, resp.Reason, st.Cursor, c))
	}
	tl, rep := parse.Timeline(resp.Parts, pageID, id.Base.String())
	d.GQL.Parsed(resp, rep.OK())
	if rep.OK() {
		d.Shadow.CompareTimeline("timeline", resp, tl, pageID, id.Base.String())
	}
	for _, f := range rep.Optional {
		metrics.ParseMissingField.WithLabelValues("timeline", f).Inc()
	}
	if !rep.OK() {
		metrics.ParseTotal.WithLabelValues("timeline", "1", "drift").Inc()
		return end(classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), st.Cursor, c))
	}
	metrics.ParseTotal.WithLabelValues("timeline", "1", "ok").Inc()
	return tl, false, nil
}

// looked records the posts a page of the job's timeline scan gave, and
// whether the timeline ended there, for the job's coverage record. The scan
// doesn't depend on it.
func (d *Deps) looked(ctx context.Context, t *taskv1.Task, posts []parse.PostBundle, end bool) {
	var read, pinned []time.Time
	for _, pb := range posts {
		switch p := pb.Post; {
		case p.CreatedAt == nil:
		case p.GetIsPinned():
			pinned = append(pinned, p.CreatedAt.AsTime())
		default:
			read = append(read, p.CreatedAt.AsTime())
		}
	}
	if err := d.Jobs.Looked(ctx, t.JobId, read, pinned, end); err != nil {
		slog.Warn("page: how far the job looked was not recorded", "job", t.JobId, "err", err)
	}
}

// commentsTask decides whether a post's comments must be (re)collected. A
// short look leaves those of a post read before to the next one that goes
// back (shortLook).
func (s *PageStage) commentsTask(ctx context.Context, t *taskv1.Task, mode fbv1.CrawlMode, p *fbv1.Post, short bool) (*taskv1.Task, string) {
	lim := t.Limits
	reported := p.GetCommentCount()
	if !lim.GetIncludeComments() {
		return nil, jobs.PostSkipped
	}
	if reported == 0 && p.CommentCount != nil {
		return nil, jobs.PostComplete // nothing to collect
	}
	scope := &taskv1.PostScope{PostId: p.PostId, PageId: p.PageId, PostCreatedAt: p.CreatedAt,
		FeedbackId: p.FeedbackId, ReportedCommentCount: reported, Permalink: p.Permalink}
	if scope.FeedbackId == "" {
		scope.FeedbackId = parse.FeedbackID(p.PostId)
	}
	cmode := fbv1.CrawlMode_CRAWL_MODE_FULL
	if mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		// A post no whole read of which ever ended is read whole, like one
		// never read.
		if prev, ok := s.D.Ckpt.GetPost(ctx, p.PostId); ok && (prev.ReadToEnd() || t.Lane == taskv1.Lane_LANE_P0) {
			// A post one of whose reply threads was lost is never skipped;
			// PostStage reads it whole.
			if reported <= prev.Reported && prev.ThreadsComplete && s.D.Ckpt.Incomplete(ctx, p.PostId) == "" {
				return nil, jobs.PostSkipped
			}
			if short && !s.D.waits(ctx, p.PostId) {
				metrics.LeftOut.WithLabelValues("posts_until_look").Inc()
				return nil, jobs.PostSkipped
			}
			if t.Hot && s.D.now().Sub(p.CreatedAt.AsTime()) >= s.D.Cfg.Scheduler.HotPages.CommentsFresh && s.D.hotRest(t, prev.ReadAt) {
				return nil, jobs.PostSkipped // a later check reads it
			}
			cmode = fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL
			if prev.NewestComment > 0 {
				scope.CommentsWatermark = timestamppb.New(time.Unix(prev.NewestComment, 0))
			}
			scope.CommentsSeen = s.D.accounted(t, prev)
		}
	}
	return task.NewPost(t, cmode, scope), ""
}

// accounted is how many of a post's comments its last reading accounts for, to
// tell what its count has grown by since. That is the count the reading was
// queued with. Where looks back are hours apart, a post that waits long gets
// comments its count doesn't have yet, and the reading brings them: without
// them in the sum, the next look would take them for replies nobody found,
// and have the whole post read again.
func (d *Deps) accounted(t *taskv1.Task, pc checkpoint.PostCache) int64 {
	if !d.looksApart(t) {
		return pc.Reported
	}
	return pc.Reported + pc.Late
}

// hotRest reports whether a hot page's check is too soon after last (unix)
// for a read that scheduler.hot_pages.comments_interval paces. Checks come
// every scheduler.hot_pages.interval, so the read falls on the check nearest
// to that interval.
func (d *Deps) hotRest(t *taskv1.Task, last int64) bool {
	if !t.Hot {
		return false
	}
	h := d.Cfg.Scheduler.HotPages
	return d.now().Sub(time.Unix(last, 0)) < h.CommentsInterval-h.Interval/2
}

func (d *Deps) emitUnavailable(ctx context.Context, t *taskv1.Task, sc *taskv1.PageScope) error {
	if sc.PageId == 0 {
		return nil
	}
	b := d.Producer.NewBatch()
	p := &fbv1.Page{PageId: sc.PageId, RequestedRef: sc.PageRef, Status: fbv1.PageStatus_PAGE_STATUS_UNAVAILABLE}
	if err := d.Emit.Page(ctx, b, emit.Source{JobID: t.JobId, Query: "page_html", Mode: t.Mode}, p); err != nil {
		return err
	}
	return b.Wait(ctx)
}

// passNewest is the newest post time a finished timeline pass records as
// the page's watermark (zero: leave it). An incremental pass cut short by
// walls didn't reach its old watermark: the posts between where it stopped
// and the watermark are still unread, so the watermark stays and the next
// pass reads back to it again. (A pass stopped by the job's max_posts
// advances it: the posts past the cap are left out on purpose.)
func passNewest(st checkpoint.State, mode fbv1.CrawlMode, truncated bool) time.Time {
	if st.NewestSeenUnix <= 0 || truncated && mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		return time.Time{}
	}
	return time.Unix(st.NewestSeenUnix, 0).UTC()
}

// brought reports whether the pass t is a segment of has read a page: in this
// segment or in one before it. One walled off from the start has not.
func brought(t *taskv1.Task, st checkpoint.State) bool { return st.Pages > 0 || t.Seq > 0 }

// wallTruncates records a login wall at cursor and reports whether it has
// now been seen on enough distinct identities to call the stream truncated.
func wallTruncates(st *checkpoint.State, cursor string) bool {
	if st.WallCursor != cursor {
		st.WallCursor, st.Walls = cursor, 0
	}
	st.Walls++
	return st.Walls >= 2
}
