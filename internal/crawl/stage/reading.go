package stage

import (
	"context"
	"log/slog"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// A post's comments are read by one task at a time (crawler.
// one_reading_per_post). A long reading goes in segments, and between them the
// post is free: without this, every run of the page that came meanwhile would
// begin the post again, since no whole read of it has ended, and the readings
// would take turns until none did. So a reading is noted from its first
// request to its end (jobs.Reading), and whoever asks for the post meanwhile
// leaves it to that one. What the post gained since it began is growth to the
// page's next run. When the note can't be read, the task reads.

func (d *Deps) oneReading(t *taskv1.Task) bool {
	return d.Cfg != nil && d.Cfg.Crawler.OneReadingPerPost && t.JobId != "" && t.GetPost() != nil
}

// readingOf is the reading t belongs to; st has what earlier tries of it read.
func (d *Deps) readingOf(t *taskv1.Task, st checkpoint.State) jobs.Reading {
	r := jobs.ReadingOf(t, d.Cfg.Crawler.NewPosts, d.now())
	r.Begun = r.Begun || st.Pages > 0 || st.Cursor != ""
	return r
}

// beingRead returns the reading under way that t leaves its post to, nil when
// t is to read it. An on-demand task always reads: its client waits for it.
func (d *Deps) beingRead(ctx context.Context, t *taskv1.Task, st checkpoint.State) *jobs.Reading {
	if !d.oneReading(t) || t.Lane == taskv1.Lane_LANE_P0 {
		return nil
	}
	cur, leave, err := d.Jobs.ReadBy(ctx, t.GetPost().PostId, d.readingOf(t, st))
	if err != nil {
		slog.Warn("post: whether another task reads the post is not known", "task", t.TaskId, "err", err)
	}
	if err != nil || !leave {
		return nil
	}
	return &cur
}

// startReading notes t's reading as the one under way, or returns the one
// that t leaves the post to after all. The note says that all comments, or all
// new ones, will be read, so a task that stops at its job's cap, or after an old
// post's top comments, has none, nor an on-demand one for what is new, which
// may leave out more.
func (d *Deps) startReading(ctx context.Context, t *taskv1.Task, st checkpoint.State) *jobs.Reading {
	onDemand := t.Lane == taskv1.Lane_LANE_P0
	if !d.oneReading(t) || t.Limits.GetMaxCommentsPerPost() > 0 || t.GetPost().TopLeft > 0 || onDemand && t.Mode == fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		return d.beingRead(ctx, t, st)
	}
	cur, leave, err := d.Jobs.StartReading(ctx, t.GetPost().PostId, d.readingOf(t, st))
	if err != nil {
		slog.Warn("post: the reading was not noted", "task", t.TaskId, "err", err)
	}
	if err != nil || !leave || onDemand {
		return nil
	}
	return &cur
}

// readingGoesOn notes the reading's next segment, which goes to its line.
func (d *Deps) readingGoesOn(ctx context.Context, next *taskv1.Task) {
	if !d.oneReading(next) {
		return
	}
	if err := d.Jobs.ReadingGoesOn(ctx, next.GetPost().PostId, d.readingOf(next, checkpoint.State{})); err != nil {
		slog.Warn("post: the reading's next segment was not noted", "task", next.TaskId, "err", err)
	}
}

func (d *Deps) readingEnds(ctx context.Context, t *taskv1.Task) {
	if !d.oneReading(t) {
		return
	}
	// A note left behind holds nothing up: the job no longer counts on t.
	if err := d.Jobs.EndReading(ctx, t.GetPost().PostId, t.LineageId); err != nil {
		slog.Debug("post: the reading's note was not removed", "task", t.TaskId, "err", err)
	}
}

// leaveTo ends t, which leaves its post to cur, and returns its counters: c
// has what its earlier tries read. What t has stored stays; the job's state of
// the post is for cur to tell when they are of one job.
func (d *Deps) leaveTo(ctx context.Context, t *taskv1.Task, cur *jobs.Reading, st checkpoint.State, c map[string]int64) map[string]int64 {
	metrics.PostsBeingRead.WithLabelValues("task").Inc()
	c["posts_being_read"]++
	if cur.Job != t.JobId {
		if err := d.Jobs.LeavePost(ctx, t.JobId, t.GetPost().PostId, d.readingOf(t, st).Begun); err != nil {
			slog.Warn("post: that the job leaves it was not recorded", "task", t.TaskId, "err", err)
		}
	}
	return c
}
