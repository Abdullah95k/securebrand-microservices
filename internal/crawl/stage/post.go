package stage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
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

// incrementalOlderStop: newest-first incremental reads stop after this many
// consecutive comments older than the watermark.
const incrementalOlderStop = 5

// PostStage paginates a post's top-level comments (with any inline replies)
// and spawns a thread task per reply thread that needs its own pagination.
type PostStage struct{ D *Deps }

func (s *PostStage) Run(ctx context.Context, t *taskv1.Task) Outcome {
	if t.GetMissing() != nil {
		return s.D.missing(ctx, t)
	}
	out := s.read(ctx, t)
	switch out.Result {
	case Retry:
		s.D.waitAgain(ctx, out.Next)
	case Continue:
		s.D.readingGoesOn(ctx, out.Next)
	case Done, Fail:
		s.D.readingEnds(ctx, t)
	}
	return out
}

func (s *PostStage) read(ctx context.Context, t *taskv1.Task) Outcome {
	d := s.D
	sc := t.GetPost()
	c := map[string]int64{}
	if sc == nil {
		return Outcome{Result: Fail, Reason: "post task without post scope"}
	}
	alreadyRead := func() Outcome {
		c["posts_already_read"]++
		metrics.PostsAlreadyRead.WithLabelValues(topics.LaneName(t.Lane)).Inc()
		_ = d.Jobs.UpdatePostState(ctx, t.JobId, sc.PostId, jobs.PostSkipped)
		return done(c)
	}
	if d.readSince(ctx, t, sc) {
		return alreadyRead()
	}
	asked := time.Now()
	id, err := d.identity(ctx, "comments", t)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.giveBack(ctx, id)
	started := time.Now() // yield_after counts from here, not from the wait for the identity
	if o := d.overtaken(ctx, t); o != nil {
		return *o
	}
	if started.Sub(asked) > readMargin && d.readSince(ctx, t, sc) {
		return alreadyRead() // by another task, while this one waited
	}
	if pl, err := d.ensureBootstrapped(ctx, id, sc.PageId, t.Lane, c); err != nil {
		switch {
		case pl != nil:
			return classOutcome(t, pl.Class, pl.Reason, t.Cursor, c)
		case errors.Is(err, session.ErrPaced):
			return pacedRetry(t, t.Cursor, err, c)
		}
		return retry(t, t.Cursor, "30s", "bootstrap: "+err.Error(), c)
	}

	st, _, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	if err != nil {
		return retry(t, "", "30s", "checkpoint: "+err.Error(), c)
	}
	if t.Seq == 0 && st.Pages == 0 && st.Cursor == "" && t.Cursor == "" {
		st.Top = d.topComments(ctx, t, sc) // before readWhole: only a first reading has a limit
		sc.TopLeft = st.Top
	} else if st.Top > 0 {
		sc.TopLeft = st.Top
	}
	d.readWhole(ctx, t, sc, &st, c)
	st.Resume(c)
	if st.Cursor == "" {
		st.Cursor = t.Cursor
	}

	if cur := d.startReading(ctx, t, st); cur != nil {
		return done(d.leaveTo(ctx, t, cur, st, c)) // it began while this one waited
	}
	d.stopWaiting(ctx, t, sc, st)
	if sc.CountedAt == nil && t.Seq == 0 {
		sc.CountedAt = t.EnqueuedAt
	}
	if d.looksApart(t) {
		// A refresh takes the stored count for read. Checks that didn't look
		// back may have raised it since the last reading.
		if pc, ok := d.Ckpt.GetPost(ctx, sc.PostId); ok {
			sc.CommentsSeen = min(sc.CommentsSeen, d.accounted(t, pc))
		}
	}

	query := "comments"
	// The read stops after comments older than watermark (a minute of
	// overlap before the newest comment stored); comments after newSince
	// (that newest comment) count as new.
	var watermark, newSince time.Time
	if t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL && sc.CommentsWatermark != nil {
		query = "comments_newest"
		newSince = sc.CommentsWatermark.AsTime()
		watermark = newSince.Add(-time.Minute)
	}
	q, _ := d.GQL.Registry.Get(query)
	src := emit.Source{JobID: t.JobId, Query: query, DocID: q.DocID, ParserVersion: parse.CommentsVersion, Mode: t.Mode}
	cc := parse.CommentContext{PostID: sc.PostId, PageID: sc.PageId, PostCreatedAt: sc.PostCreatedAt,
		PageAuthorID: strconv.FormatInt(sc.PageId, 10)}

	pass, err := d.fullPass(ctx, t, &st)
	if err != nil {
		return retry(t, st.Cursor, "30s", "full pass: "+err.Error(), c)
	}

	finished, truncated, exhausted, capped := false, false, false, false
	var olderRun int
	var reported int64 // Facebook's comment count on the last page read
	for !finished {
		if kafka.IsDraining(ctx) || st.Pages >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			break
		}
		if d.Jobs.Cancelled(ctx, t.JobId) {
			return done(map[string]int64{"cancelled": 1})
		}
		vars := map[string]any{"feedback_id": sc.FeedbackId}
		if st.Cursor != "" {
			vars["cursor"] = st.Cursor
		}
		asked, first := d.now(), t.Seq == 0 && st.Pages == 0 && st.Cursor == ""
		if first {
			st.Began = asked.UnixMilli()
		}
		resp, err := d.GQL.Do(ctx, id, graphql.Request{Query: query, Vars: vars, PageID: sc.PageId,
			Fast: t.Lane == taskv1.Lane_LANE_P0, Lane: topics.LaneName(t.Lane), Referer: sc.Permalink})
		c["requests"]++
		if err != nil {
			c["transport_errors"]++
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		c["wire_bytes"] += resp.BytesIn + resp.BytesOut
		if resp.Class == detect.LoginWall {
			if wallTruncates(&st, st.Cursor) {
				truncated = true
				break
			}
			_ = d.saveCkpt(ctx, t, st, c)
		}
		if resp.Class != detect.OK {
			return classOutcome(t, resp.Class, resp.Reason, st.Cursor, c)
		}
		res, rep := parse.Comments(resp.Parts, cc)
		d.GQL.Parsed(resp, rep.OK())
		if rep.OK() {
			d.Shadow.CompareComments(query, resp, res, cc)
		}
		for _, f := range rep.Optional {
			metrics.ParseMissingField.WithLabelValues(query, f).Inc()
		}
		if !rep.OK() {
			metrics.ParseTotal.WithLabelValues(query, "1", "drift").Inc()
			return classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), st.Cursor, c)
		}
		metrics.ParseTotal.WithLabelValues(query, "1", "ok").Inc()
		if len(res.Comments) > 0 {
			id.GaveComments()
		}
		if res.NodeNull && st.Pages == 0 {
			if err := d.readGone(ctx, t, id, src, c); err != nil {
				return retry(t, st.Cursor, "30s", "missing posts: "+err.Error(), c)
			}
			_ = d.Jobs.UpdatePostState(ctx, t.JobId, sc.PostId, jobs.PostComplete)
			c["posts_unavailable"]++
			return done(c)
		}

		b := d.Producer.NewBatch()
		n, older, err := emitComments(ctx, d, b, t, src, res, watermark, newSince, &st, c)
		if err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		if sc.CountedAt != nil {
			for _, cb := range res.Comments {
				if at := cb.Comment.CreatedAt; at != nil && at.AsTime().After(sc.CountedAt.AsTime()) {
					st.LateSeen++
				}
			}
		}
		if !watermark.IsZero() {
			if n > 0 && older == n {
				olderRun += older
			} else {
				olderRun = older
			}
		}
		threads, left := s.threads(ctx, t, res.Threads)
		st.LeftOut = st.LeftOut || left
		if err := b.Wait(ctx); err != nil {
			return retry(t, st.Cursor, "30s", "produce: "+err.Error(), c)
		}
		if err := d.spawn(ctx, threads...); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		if res.TotalCount > 0 {
			reported = res.TotalCount
		}
		top := topLevelSeen(res)
		if pass {
			if err := d.Jobs.AddSeen(ctx, t.JobId, sc.PostId, top); err != nil {
				return retry(t, st.Cursor, "30s", "seen: "+err.Error(), c)
			}
		}
		st.TopSeen += int64(len(top))
		c["threads_spawned"] += int64(len(threads))
		if first {
			d.readBegan(ctx, t, asked, sc.PostId)
			if err := d.readThere(ctx, t, src); err != nil {
				slog.Warn("post: that it is there was not recorded", "job", t.JobId, "err", err)
			}
		}
		st.Pages++
		st.Walls, st.WallCursor = 0, ""
		max := t.Limits.GetMaxCommentsPerPost()
		switch {
		case !res.PageInfo.HasNext || res.PageInfo.EndCursor == "":
			finished, exhausted = true, true
		case !watermark.IsZero() && olderRun >= incrementalOlderStop:
			finished = true
		case max > 0 && st.ItemsSeen >= max, sc.TopLeft > 0 && st.TopSeen >= sc.TopLeft:
			finished, capped = true, true
		default:
			st.Cursor = res.PageInfo.EndCursor
		}
		if err := d.saveCkpt(ctx, t, st, c); err != nil {
			slog.Warn("post: checkpoint save failed", "err", err)
		}
	}
	c["comment_pages"] += int64(st.Pages)

	if finished || truncated {
		if pass && exhausted && !truncated {
			reported := reported
			if reported == 0 && !t.Limits.GetIncludeReplies() {
				reported = jobs.RepliesUnread
			}
			if err := d.Jobs.EndPass(ctx, t.JobId, t.LineageId, sc.PostId, sc.PostCreatedAt.AsTime(), reported); err != nil {
				return retry(t, st.Cursor, "30s", "full pass: "+err.Error(), c)
			}
		}
		prev, known := d.Ckpt.GetPost(ctx, sc.PostId)
		topOnly := sc.TopLeft > 0 && (!exhausted || truncated || sc.LeftOut || st.LeftOut)
		// A reading of what is new doesn't bring what an earlier one left out.
		leavesOut := topOnly || sc.LeftOut || st.LeftOut || prev.LeftOut && t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL ||
			d.leftByThreads(ctx, t, exhausted && !truncated && t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL)
		if topOnly && !truncated {
			leftOut("posts_top_only", 1)
		}
		state := jobs.PostComplete
		if truncated {
			state = jobs.PostTruncated
			c["posts_truncated"]++
		} else if (capped || leavesOut) && d.Cfg.Contract.PublishesCoverage() {
			state = jobs.PostCapped
		}
		_ = d.Jobs.UpdatePostState(ctx, t.JobId, sc.PostId, state)
		if brought(t, st) {
			if err := d.Jobs.PostRead(ctx, t.JobId, sc.PostId, state); err != nil {
				slog.Warn("post: the reading was not recorded; its comments are counted when the job ends", "job", t.JobId, "err", err)
			}
		}
		newest := prev.NewestComment
		if st.NewestSeenUnix > newest {
			newest = st.NewestSeenUnix
		}
		pc := checkpoint.PostCache{Reported: sc.ReportedCommentCount, NewestComment: newest, ThreadsComplete: !truncated,
			ReadAt: d.now().Unix(), FullAt: prev.FullAt, Left: truncated || capped, Answered: reported,
			Late: sc.LateSeen + st.LateSeen, LeftOut: leavesOut,
			TopOnly: topOnly || prev.TopOnly && t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL}
		if t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL && (!capped || t.Lane != taskv1.Lane_LANE_P0) {
			pc.FullAt = pc.ReadAt
		}
		if sc.IncompleteMark != "" && exhausted && !truncated && t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
			_ = d.Ckpt.ClearIncomplete(ctx, sc.PostId, sc.IncompleteMark)
		}
		// An incremental newest-first pass cannot see replies added to older
		// comments. If the count grew more than the new comments the pass
		// found (in every segment; the older ones read before stopping don't
		// count), do a full pass. A hot page's checks come too often to
		// read a busy post whole each time: within comments_interval of its
		// last full pass, what wasn't found stays uncounted, so that a
		// later check sees the growth again and does the pass.
		out := done(c)
		if t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL && !truncated {
			grew := sc.ReportedCommentCount - sc.CommentsSeen
			found := sc.NewSeen + st.NewSeen
			counted := found // those the count has
			if d.looksApart(t) {
				counted = max(found-pc.Late, 0)
			}
			pc.Left = pc.Left || !known || mayHaveMissed(sc, prev, d.accounted(t, prev), counted, found, reported)
			if pc.Left && d.Cfg.Contract.PublishesCoverage() {
				// Forgotten again when the pass below begins.
				if err := d.Jobs.ReadBehind(ctx, t.JobId, sc.PostId); err != nil {
					return retry(t, st.Cursor, "30s", "reading: "+err.Error(), c)
				}
			}
			switch {
			case grew > 0 && counted < grew && !d.hotRest(t, prev.FullAt):
				whole := task.NewPost(t, fbv1.CrawlMode_CRAWL_MODE_RECRAWL, cloneScope(sc))
				if d.joinWaiting(ctx, whole, "recrawl") == "" {
					out.FollowUps = append(out.FollowUps, whole)
					c["recrawls_spawned"]++
					metrics.GrowthRecrawls.Inc()
				}
			case t.Hot && known:
				pc.Reported, pc.Late = min(pc.Reported, prev.Reported+found), 0
			}
		}
		noteRead(&pc, prev, t, began(sc, st), sc.CommentsSeen+sc.NewSeen+st.NewSeen)
		_ = d.Ckpt.SetPost(ctx, sc.PostId, pc)
		return out
	}
	next := task.Continuation(t, st.Cursor)
	next.GetPost().NewSeen = sc.NewSeen + st.NewSeen // after its id is set, which must not depend on it
	next.GetPost().LateSeen = sc.LateSeen + st.LateSeen
	next.GetPost().LeftOut = sc.LeftOut || st.LeftOut
	if sc.TopLeft > 0 {
		next.GetPost().TopLeft = max(sc.TopLeft-st.TopSeen, 1)
	}
	if b := began(sc, st); b > 0 {
		next.GetPost().ReadBegan = timestamppb.New(time.UnixMilli(b))
	}
	metrics.TaskYields.WithLabelValues("post").Inc()
	return Outcome{Result: Continue, Next: next, Counters: c}
}

// began is when the pass a segment belongs to sent its first request (unix
// ms; 0 = not known).
func began(sc *taskv1.PostScope, st checkpoint.State) int64 {
	if sc.ReadBegan != nil {
		return sc.ReadBegan.AsTime().UnixMilli()
	}
	return st.Began
}

// readMargin allows for the clocks of two pods: a read counts as begun after
// a task was queued only when it is this much later.
const readMargin = 2 * time.Second

// readSince reports whether t has nothing left to bring: a read of the
// post's comments began after t was queued, ended, and left nothing out. A
// page's every run queues a post again while its comments wait to be read
// (unless the one waiting stands for them all: crawler.join_queued_posts), so
// the first of those tasks reads the post and the others end here, without a
// session or a request (crawler.skip_read_posts).
//
// Only a task that has not begun itself is asked, and never an on-demand
// one. A task that reads the post whole needs a whole read since; one that
// reads what is new needs a read that accounts for the count it was queued
// for. A post with an incomplete mark is always read.
func (d *Deps) readSince(ctx context.Context, t *taskv1.Task, sc *taskv1.PostScope) bool {
	if !d.Cfg.Crawler.SkipReadPosts || t.Lane == taskv1.Lane_LANE_P0 || t.EnqueuedAt == nil ||
		t.Seq != 0 || t.Cursor != "" || sc.IncompleteMark != "" {
		return false
	}
	pc, ok := d.Ckpt.GetPost(ctx, sc.PostId)
	if !ok || !pc.ThreadsComplete || pc.Left && !pc.TopOnly {
		return false
	}
	// What was left out on purpose is nothing left to bring as long as t
	// would leave it out too.
	if pc.TopOnly && t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL && d.topComments(ctx, t, sc) == 0 {
		return false
	}
	if pc.LeftOut || d.Ckpt.LeftOut(ctx, sc.PostId) {
		if less, _ := d.lessImportant(ctx, t, sc.PageId); !less {
			return false
		}
	}
	asked, reported := t.EnqueuedAt.AsTime(), sc.ReportedCommentCount
	if w, ok := d.waiting(ctx, t); ok { // asked for again since
		reported = max(reported, w.Count)
		if w.At.After(asked) {
			asked = w.At
		}
	}
	queued := asked.Add(readMargin).UnixMilli()
	switch {
	case pc.FullBegan > queued:
	case t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL && pc.Began > queued && reported <= pc.Covers:
	default:
		return false
	}
	if d.Ckpt.Incomplete(ctx, sc.PostId) != "" {
		return false
	}
	if st, _, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq); err != nil || st.Pages != 0 || st.Cursor != "" {
		return false
	}
	if reported > pc.Reported {
		// Accounted for too: the page's next run must not take it for growth.
		pc.Late = max(pc.Late-(reported-pc.Reported), 0)
		pc.Reported = reported
		_ = d.Ckpt.SetPost(ctx, sc.PostId, pc)
	}
	return true
}

// noteRead records in pc, for readSince, when the read that ends began and
// the comment count it accounts for. seen is the count stored before it plus
// the new comments it found. An on-demand read, whose limits are the
// client's, changes nothing.
func noteRead(pc *checkpoint.PostCache, prev checkpoint.PostCache, t *taskv1.Task, began, seen int64) {
	pc.Began, pc.FullBegan, pc.Covers = prev.Began, prev.FullBegan, prev.Covers
	if t.Lane == taskv1.Lane_LANE_P0 || began == 0 {
		return
	}
	pc.Began, pc.Covers = began, pc.Reported
	if t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		pc.Covers = max(pc.Covers, seen)
	} else {
		pc.FullBegan = began
	}
}

// mayHaveMissed reports whether an incremental read, which stops at the
// comments already stored, may have left some unread: replies to older
// comments (a page's answers often are), or what an earlier reading left.
// seen is what the reading before accounts for (accounted), found how many new
// comments this one brought, counted those of them that were there when its
// task's count was given, answered Facebook's count in its last answer.
func mayHaveMissed(sc *taskv1.PostScope, prev checkpoint.PostCache, seen, counted, found, answered int64) bool {
	if prev.Left || sc.ReportedCommentCount > seen+counted {
		return true
	}
	if sc.ReportedCommentCount > sc.CommentsSeen || seen > prev.Reported && sc.ReportedCommentCount > prev.Reported {
		return false // the timeline's new count is accounted for
	}
	// A refresh: the count it was given is the stored one, which tells
	// nothing new. Only the answers' own count can.
	return answered == 0 || prev.Answered == 0 || answered > prev.Answered+found
}

// readBegan records that a reading of the posts' comments, asked for at at,
// brought its first page, for the posts' coverage. The reading doesn't
// depend on it: a post without it sends none.
func (d *Deps) readBegan(ctx context.Context, t *taskv1.Task, at time.Time, posts ...int64) {
	if !d.Cfg.Contract.PublishesCoverage() {
		return
	}
	if err := d.Jobs.ReadBegan(ctx, t.JobId, at, posts...); err != nil {
		slog.Warn("post: when a reading began was not recorded", "job", t.JobId, "err", err)
	}
}

// saveCkpt saves the segment's resume point with its counters so far.
func (d *Deps) saveCkpt(ctx context.Context, t *taskv1.Task, st checkpoint.State, c map[string]int64) error {
	st.Counters = maps.Clone(c)
	return d.Ckpt.Save(ctx, t.LineageId, t.Seq, st)
}

// fullPass reports whether this segment belongs to a full pass over a
// known post's comments, whose seen ids let the finalizer find deleted
// comments. Only a lineage that starts from the first page, on a recrawl or
// on a full read of a post crawled before, begins a pass; later segments and
// retries follow that decision.
func (d *Deps) fullPass(ctx context.Context, t *taskv1.Task, st *checkpoint.State) (bool, error) {
	sc := t.GetPost()
	if !d.Cfg.Scheduler.PostRefresh.DetectDeletions || t.JobId == "" || sc.TopLeft > 0 ||
		(t.Mode != fbv1.CrawlMode_CRAWL_MODE_RECRAWL && t.Mode != fbv1.CrawlMode_CRAWL_MODE_FULL) {
		return false, nil
	}
	if t.Seq == 0 && st.Pages == 0 && st.Cursor == "" {
		known := t.Mode == fbv1.CrawlMode_CRAWL_MODE_RECRAWL
		if !known {
			_, known = d.Ckpt.GetPost(ctx, sc.PostId)
		}
		if known {
			return true, d.Jobs.BeginPass(ctx, t.JobId, t.LineageId, sc.PostId, time.Now())
		}
	}
	return d.Jobs.InPass(ctx, t.JobId, t.LineageId)
}

func topLevelSeen(res parse.CommentsResult) []jobs.SeenComment {
	out := make([]jobs.SeenComment, 0, len(res.Comments))
	for _, cb := range res.Comments {
		if cb.Comment.Depth == 0 {
			out = append(out, jobs.SeenComment{ID: cb.Comment.CommentId, Replies: cb.Comment.GetReplyCount()})
		}
	}
	return out
}

func cloneScope(sc *taskv1.PostScope) *taskv1.PostScope {
	cp := proto.Clone(sc).(*taskv1.PostScope)
	cp.CommentsWatermark, cp.LateSeen, cp.LeftOut = nil, 0, false
	return cp
}

// emitComments publishes one page of comments and their media. It returns
// how many comments were seen and how many were older than watermark, and
// counts those after newSince in st.NewSeen.
func emitComments(ctx context.Context, d *Deps, b *kafka.Batch, t *taskv1.Task, src emit.Source, res parse.CommentsResult,
	watermark, newSince time.Time, st *checkpoint.State, c map[string]int64) (int, int, error) {
	older := 0
	// A comment stored under a replacement stays under it, whatever ID its
	// author has today (D-127).
	cms := make([]*fbv1.Comment, len(res.Comments))
	for i, cb := range res.Comments {
		cms[i] = cb.Comment
	}
	if err := d.Emit.Suppression.KeepComments(ctx, cms...); err != nil {
		return 0, 0, err
	}
	for _, cb := range res.Comments {
		cm := cb.Comment
		if cm.CreatedAt != nil {
			if u := cm.CreatedAt.AsTime().Unix(); u > st.NewestSeenUnix {
				st.NewestSeenUnix = u
			}
		}
		if !watermark.IsZero() && cm.CreatedAt != nil && cm.CreatedAt.AsTime().Before(watermark) {
			older++
		}
		if newSince.IsZero() || cm.CreatedAt == nil || cm.CreatedAt.AsTime().After(newSince) {
			st.NewSeen++
		}
		keep, err := d.Emit.Comment(ctx, b, src, cm)
		if err != nil {
			return 0, 0, err
		}
		st.ItemsSeen++
		if cm.Depth > 0 {
			c["replies"]++
		} else {
			c["comments"]++
		}
		if !keep {
			c["comments_redacted"]++
			continue
		}
		for _, m := range cb.Media {
			m.AuthorKey = cm.GetAuthor().GetAuthorKey() // so an erasure can find it in flight
		}
		n, err := d.media(ctx, b, t, src, cb.Media, true)
		if err != nil {
			return 0, 0, err
		}
		c["media_queued"] += n
	}
	n, err := d.authorPictures(ctx, b, t, src, res.Comments)
	if err != nil {
		return 0, 0, err
	}
	c["author_pictures_queued"] += n
	return len(res.Comments), older, nil
}

// threads returns the reply-thread tasks to spawn, and whether some of the
// threads are left out because of crawler.less_important.
func (s *PostStage) threads(ctx context.Context, t *taskv1.Task, refs []parse.ThreadRef) (tasks []*taskv1.Task, left bool) {
	sc := t.GetPost()
	tasks, small := threadTasks(ctx, s.D, t, refs, sc.PostId, sc.PageId, sc.PostCreatedAt)
	if sc.TopLeft > 0 {
		leftOut("threads_old_posts", len(tasks)+small)
		return nil, len(tasks)+small > 0
	}
	leftOut("threads_small", small)
	return tasks, small > 0
}

// threadTasks turns reply-thread references into thread tasks, skipping
// threads beyond max depth and, in incremental mode, unchanged threads. small
// is how many it leaves out for having few replies (smallThread).
func threadTasks(ctx context.Context, d *Deps, t *taskv1.Task, refs []parse.ThreadRef, postID, pageID int64, created *timestamppb.Timestamp) (out []*taskv1.Task, small int) {
	lim := t.Limits
	if !lim.GetIncludeReplies() {
		return nil, 0
	}
	maxDepth := lim.GetMaxDepth()
	if maxDepth <= 0 {
		maxDepth = 3
	}
	skipRead := d.Cfg.Crawler.SkipReadThreads && t.Lane != taskv1.Lane_LANE_P0
	if skipRead && len(refs) > 0 && t.Kind == taskv1.Kind_KIND_POST && d.Ckpt.LeftOut(ctx, postID) {
		// Below a thread that was read, short ones weren't; now they are due.
		if less, known := d.lessImportant(ctx, t, pageID); known && !less {
			skipRead = false
		}
	}
	for _, th := range refs {
		if th.Depth+1 >= maxDepth || th.FeedbackID == "" {
			continue
		}
		few := d.smallThread(ctx, t, pageID, th.ReplyCount)
		if skipRead || few || t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
			if prev, ok := d.Ckpt.GetThread(ctx, th.CommentID); ok && th.ReplyCount <= prev {
				if skipRead && th.ReplyCount < prev {
					// Some were deleted: the next one added is growth again.
					_ = d.Ckpt.SetThread(ctx, th.CommentID, th.ReplyCount)
				}
				if skipRead && t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
					metrics.LeftOut.WithLabelValues("threads_unchanged").Inc()
				}
				continue
			}
		}
		if few {
			small++
			continue
		}
		out = append(out, task.NewThread(t, fbv1.CrawlMode_CRAWL_MODE_FULL, &taskv1.ThreadScope{
			PostId: postID, PageId: pageID, PostCreatedAt: created, CommentId: th.CommentID,
			RootCommentId: th.RootCommentID, Depth: th.Depth + 1, FeedbackId: th.FeedbackID,
			ExpansionToken: th.ExpansionToken, ReportedReplyCount: th.ReplyCount,
		}))
	}
	return out, small
}

// readWhole makes a pass that would take only what is new read the post
// whole, whoever planned it, when a newest-first read would never reach what
// is missing:
//
//   - One of the post's reply threads was lost since its last pass. The pass
//     keeps the mark it began with (continuations and retries carry it) and
//     clears it once it has read the post whole.
//   - No whole read of the post ever ended: the rest of it was lost in a
//     queue, with some comments stored. An on-demand pass stays as asked.
//   - Some of it was left out while its page was less important, and the page
//     no longer is (crawler.less_important).
//
// A retry of a pass already under way (st, its checkpoint, has progress)
// takes neither: its saved cursor belongs to its own read, and the threads it
// spawned are done for this job, so a mark set meanwhile is left for the next
// pass.
func (d *Deps) readWhole(ctx context.Context, t *taskv1.Task, sc *taskv1.PostScope, st *checkpoint.State, c map[string]int64) {
	whole := func() {
		if t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
			t.Mode, sc.CommentsWatermark, st.Whole = fbv1.CrawlMode_CRAWL_MODE_FULL, nil, true
		}
	}
	if st.Whole {
		whole() // a redelivered task: its read goes on as it began
	}
	// A retry carries its cursor on the task too (the checkpoint may be
	// gone: a failed save, its TTL).
	if t.Seq != 0 || sc.IncompleteMark != "" || st.Pages != 0 || st.Cursor != "" || t.Cursor != "" {
		return
	}
	if mark := d.Ckpt.Incomplete(ctx, sc.PostId); mark != "" {
		sc.IncompleteMark = mark
		whole()
		return
	}
	if t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || t.Lane == taskv1.Lane_LANE_P0 {
		return
	}
	pc, _ := d.Ckpt.GetPost(ctx, sc.PostId)
	if !pc.ReadToEnd() {
		whole()
		c["posts_unfinished"]++
		metrics.PostsUnfinished.WithLabelValues(topics.LaneName(t.Lane)).Inc()
	} else if pc.LeftOut || d.Ckpt.LeftOut(ctx, sc.PostId) {
		if less, known := d.lessImportant(ctx, t, sc.PageId); known && !less {
			whole()
		}
	}
}

// ThreadStage paginates the replies of one comment.
type ThreadStage struct{ D *Deps }

func (s *ThreadStage) Run(ctx context.Context, t *taskv1.Task) Outcome {
	d := s.D
	sc := t.GetThread()
	c := map[string]int64{}
	if sc == nil {
		return Outcome{Result: Fail, Reason: "thread task without thread scope"}
	}
	if t.Seq == 0 && t.Cursor == "" && d.smallThread(ctx, t, sc.PageId, sc.ReportedReplyCount) {
		d.threadsLeftOut(ctx, t, 1) // queued before its page's short threads were left out
		return done(c)
	}
	id, err := d.identity(ctx, "replies", t)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.giveBack(ctx, id)
	started := time.Now() // yield_after counts from here, not from the wait for the identity
	if o := d.overtaken(ctx, t); o != nil {
		return *o
	}
	if pl, err := d.ensureBootstrapped(ctx, id, sc.PageId, t.Lane, c); err != nil {
		switch {
		case pl != nil:
			return classOutcome(t, pl.Class, pl.Reason, t.Cursor, c)
		case errors.Is(err, session.ErrPaced):
			return pacedRetry(t, t.Cursor, err, c)
		}
		return retry(t, t.Cursor, "30s", "bootstrap: "+err.Error(), c)
	}
	st, _, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	if err != nil {
		return retry(t, "", "30s", "checkpoint: "+err.Error(), c)
	}
	st.Resume(c)
	if st.Cursor == "" {
		st.Cursor = t.Cursor
	}
	q, _ := d.GQL.Registry.Get("replies")
	src := emit.Source{JobID: t.JobId, Query: "replies", DocID: q.DocID, ParserVersion: parse.CommentsVersion, Mode: t.Mode}
	cc := parse.CommentContext{PostID: sc.PostId, PageID: sc.PageId, PostCreatedAt: sc.PostCreatedAt,
		PageAuthorID: strconv.FormatInt(sc.PageId, 10), BaseDepth: sc.Depth,
		ParentCommentID: sc.CommentId, RootCommentID: sc.RootCommentId, Replies: true}

	finished, truncated := false, false
	for !finished {
		if kafka.IsDraining(ctx) || st.Pages >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			break
		}
		if d.Jobs.Cancelled(ctx, t.JobId) {
			return done(map[string]int64{"cancelled": 1})
		}
		vars := map[string]any{"feedback_id": sc.FeedbackId, "expansion_token": sc.ExpansionToken}
		if st.Cursor != "" {
			vars["cursor"] = st.Cursor
		}
		resp, err := d.GQL.Do(ctx, id, graphql.Request{Query: "replies", Vars: vars, PageID: sc.PageId,
			Fast: t.Lane == taskv1.Lane_LANE_P0, Lane: topics.LaneName(t.Lane)})
		c["requests"]++
		if err != nil {
			c["transport_errors"]++
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		c["wire_bytes"] += resp.BytesIn + resp.BytesOut
		if resp.Class == detect.LoginWall {
			if wallTruncates(&st, st.Cursor) {
				truncated = true
				break
			}
			_ = d.saveCkpt(ctx, t, st, c)
		}
		if resp.Class != detect.OK {
			return classOutcome(t, resp.Class, resp.Reason, st.Cursor, c)
		}
		res, rep := parse.Comments(resp.Parts, cc)
		d.GQL.Parsed(resp, rep.OK())
		if rep.OK() {
			d.Shadow.CompareComments("replies", resp, res, cc)
		}
		for _, f := range rep.Optional {
			metrics.ParseMissingField.WithLabelValues("replies", f).Inc()
		}
		if !rep.OK() {
			metrics.ParseTotal.WithLabelValues("replies", "1", "drift").Inc()
			return classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), st.Cursor, c)
		}
		metrics.ParseTotal.WithLabelValues("replies", "1", "ok").Inc()
		b := d.Producer.NewBatch()
		if _, _, err := emitComments(ctx, d, b, t, src, res, time.Time{}, time.Time{}, &st, c); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		nested, small := threadTasks(ctx, d, t, res.Threads, sc.PostId, sc.PageId, sc.PostCreatedAt)
		d.threadsLeftOut(ctx, t, small)
		if err := b.Wait(ctx); err != nil {
			return retry(t, st.Cursor, "30s", "produce: "+err.Error(), c)
		}
		if err := d.spawn(ctx, nested...); err != nil {
			return retry(t, st.Cursor, "30s", err.Error(), c)
		}
		c["threads_spawned"] += int64(len(nested))
		st.Pages++
		st.Walls, st.WallCursor = 0, ""
		if !res.PageInfo.HasNext || res.PageInfo.EndCursor == "" {
			finished = true
		} else {
			st.Cursor = res.PageInfo.EndCursor
		}
		if err := d.saveCkpt(ctx, t, st, c); err != nil {
			slog.Warn("thread: checkpoint save failed", "err", err)
		}
	}
	if finished || truncated {
		if truncated {
			c["threads_truncated"]++
			_ = d.Jobs.UpdatePostState(ctx, t.JobId, sc.PostId, jobs.PostTruncated)
			_ = d.Ckpt.MarkIncomplete(ctx, sc.PostId)
		} else {
			_ = d.Ckpt.SetThread(ctx, sc.CommentId, sc.ReportedReplyCount)
		}
		return done(c)
	}
	metrics.TaskYields.WithLabelValues("thread").Inc()
	return Outcome{Result: Continue, Next: task.Continuation(t, st.Cursor), Counters: c}
}
