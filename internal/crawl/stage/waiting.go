package stage

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// A post's scheduled comments task is noted while it waits for its turn
// (jobs.Waiting), so that the page's next runs leave their count with it
// instead of queueing the post again (crawler.join_queued_posts). The note
// is taken as the task's read begins: what is asked for after that is new.
// Without a note, or when one can't be read, a post is queued as if none
// waited.

// noted reports whether t is a task that is noted while it waits.
func (d *Deps) noted(t *taskv1.Task) bool {
	return d.Cfg.Crawler.JoinQueuedPosts && t.Lane == taskv1.Lane_LANE_P1 && t.JobId != "" && t.GetPost() != nil &&
		t.Seq == 0 && t.Cursor == ""
}

// joinWaiting returns the job of the task that already reads child's post, or
// waits to, or "" when child is to be queued. by tells, for the metric, what
// asks for the post.
func (d *Deps) joinWaiting(ctx context.Context, child *taskv1.Task, by string) string {
	if cur := d.beingRead(ctx, child, checkpoint.State{}); cur != nil {
		metrics.PostsBeingRead.WithLabelValues(by).Inc()
		return cur.Job
	}
	if !d.noted(child) {
		return ""
	}
	job, err := d.Jobs.JoinWaiting(ctx, child.GetPost().PostId, jobs.WaitingTask(child, d.Cfg.Crawler.NewPosts, d.now()))
	if err != nil {
		slog.Warn("page: whether a post already waits to be read is not known; queued", "err", err)
		return ""
	}
	if job != "" {
		metrics.PostsJoined.WithLabelValues(by).Inc()
	}
	return job
}

// waits reports whether a task is noted as waiting to read the post: a check
// leaves its count with it.
func (d *Deps) waits(ctx context.Context, post int64) bool {
	if !d.Cfg.Crawler.JoinQueuedPosts {
		return false
	}
	_, ok, err := d.Jobs.WaitingFor(ctx, post)
	return err == nil && ok
}

// waiting returns the note of t, if it has one.
func (d *Deps) waiting(ctx context.Context, t *taskv1.Task) (jobs.Waiting, bool) {
	if !d.noted(t) {
		return jobs.Waiting{}, false
	}
	w, ok, err := d.Jobs.WaitingFor(ctx, t.GetPost().PostId)
	return w, err == nil && ok && w.Task == t.TaskId
}

// stopWaiting takes t's note as its read begins and makes it the read that
// was last asked for: with the highest count left with it, and, when another
// task read the post meanwhile, from where that one ended.
func (d *Deps) stopWaiting(ctx context.Context, t *taskv1.Task, sc *taskv1.PostScope, st checkpoint.State) {
	if !d.noted(t) || st.Pages != 0 || st.Cursor != "" {
		return
	}
	w, ok, err := d.Jobs.TakeWaiting(ctx, sc.PostId, t.TaskId)
	if err != nil || !ok {
		return
	}
	if w.Count > sc.ReportedCommentCount {
		sc.ReportedCommentCount, sc.CountedAt = w.Count, timestamppb.New(w.At)
	}
	if t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || !w.At.After(t.EnqueuedAt.AsTime()) {
		return
	}
	if pc, ok := d.Ckpt.GetPost(ctx, sc.PostId); ok && pc.ReadAt >= t.EnqueuedAt.GetSeconds() {
		sc.CommentsSeen = d.accounted(t, pc)
		if pc.NewestComment > 0 {
			sc.CommentsWatermark = timestamppb.New(time.Unix(pc.NewestComment, 0))
		}
	}
}

// waitAgain notes a task that goes back to its line without having read
// anything.
func (d *Deps) waitAgain(ctx context.Context, next *taskv1.Task) {
	if !d.noted(next) {
		return
	}
	w := jobs.WaitingTask(next, d.Cfg.Crawler.NewPosts, d.now())
	w.At = d.now() // what was left with it went into the task; a read until now may not have it all
	if err := d.Jobs.WaitAgain(ctx, next.GetPost().PostId, w); err != nil {
		slog.Debug("post: a task's wait was not noted", "task", next.TaskId, "err", err)
	}
}
