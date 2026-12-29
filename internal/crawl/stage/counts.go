package stage

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// lateCounts reads the counts of a hot page's posts once more, at 7 and at
// 30 days (scheduler.hot_pages.late_counts). Facebook gives reactions, shares
// and views in the timeline only, so it goes down the page's timeline, with
// the requests every check sends, to the oldest post asked for, and publishes
// those posts as every reading does.
//
// It takes nothing else it passes: no other post, no comment, no file, no
// watermark, and no word of how far the job looked. The job's counters don't
// name it either: the API shows them, and which pages are hot is confidential
// (D-088).
func (d *Deps) lateCounts(ctx context.Context, t *taskv1.Task, sc *taskv1.PageScope) Outcome {
	c := map[string]int64{}
	if sc.PageId == 0 || sc.CountsFrom == nil {
		return Outcome{Result: Fail, Reason: "counts task without its page or time"}
	}
	if d.pageErased(sc.PageId) {
		return done(c)
	}
	id, err := d.identity(ctx, "timeline", t)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.giveBack(ctx, id)
	started := time.Now()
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
		st.Cursor, st.PostsSeen, st.ConsecutiveOld = t.Cursor, sc.PostsSeen, sc.ConsecutiveOld
	}
	q, _ := d.GQL.Registry.Get("timeline")
	src := emit.Source{JobID: t.JobId, Query: "timeline", DocID: q.DocID, ParserVersion: parse.TimelineVersion, Mode: t.Mode}

	finished := false
	for !finished {
		if kafka.IsDraining(ctx) || st.Pages >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			next := task.Continuation(t, st.Cursor)
			next.GetPage().PostsSeen, next.GetPage().ConsecutiveOld = st.PostsSeen, st.ConsecutiveOld
			metrics.TaskYields.WithLabelValues("page").Inc()
			return Outcome{Result: Continue, Next: next, Counters: c}
		}
		if d.Jobs.Cancelled(ctx, t.JobId) {
			return done(map[string]int64{"cancelled": 1})
		}
		at := d.now()
		tl, walled, stop := d.timelinePage(ctx, t, id, sc.PageId, &st, c)
		if stop != nil {
			return *stop
		}
		if walled || tl.NodeNull || tl.NoFeed {
			break // the page's own scan reports a page that is gone
		}
		if err := d.saw(ctx, t, at, tl.Posts); err != nil {
			return retry(t, st.Cursor, "30s", "checkpoint: "+err.Error(), c)
		}
		var asked []parse.PostBundle
		for _, pb := range tl.Posts {
			switch {
			case slices.Contains(sc.CountsOf, pb.Post.PostId):
				asked = append(asked, pb)
				st.ConsecutiveOld = 0
			case !pb.Post.CreatedAt.AsTime().Before(sc.CountsFrom.AsTime()):
				st.ConsecutiveOld = 0
			case !pb.Post.GetIsPinned():
				st.ConsecutiveOld++
			}
		}
		d.captions(ctx, id, asked) // the stored ones, so the post stays whole
		b := d.Producer.NewBatch()
		for _, pb := range asked {
			if err := d.Emit.Post(ctx, b, src, pb.Post); err != nil {
				return retry(t, st.Cursor, "30s", err.Error(), c)
			}
		}
		if err := b.Wait(ctx); err != nil {
			return retry(t, st.Cursor, "30s", "produce: "+err.Error(), c)
		}
		metrics.LateCounts.WithLabelValues("read").Add(float64(len(asked)))
		st.PostsSeen += int64(len(asked))
		st.Pages++
		st.Walls, st.WallCursor = 0, ""
		if st.ConsecutiveOld >= int32(d.Cfg.Crawler.ConsecutiveOldStop) || !tl.PageInfo.HasNext || tl.PageInfo.EndCursor == "" {
			finished = true
		} else {
			st.Cursor = tl.PageInfo.EndCursor
		}
		if err := d.saveCkpt(ctx, t, st, c); err != nil {
			slog.Warn("page: checkpoint save failed", "err", err)
		}
	}
	metrics.LateCounts.WithLabelValues("missed").Add(float64(max(0, int64(len(sc.CountsOf))-st.PostsSeen)))
	out := done(c)
	out.FollowUps = d.timelineEnd(ctx, t, sc.PageId, sc.CountsFrom.AsTime(), finished)
	return out
}
