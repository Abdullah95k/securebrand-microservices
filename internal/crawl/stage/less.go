package stage

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
)

// Less is read of pages that are less important (crawler.less_important, the
// owner, 2 Jan, D-221). It is decided as a task begins, not as it is queued:
// tasks wait for days, and a page marked important meanwhile is read whole.
// What is left out is noted with the post (PostCache.LeftOut), so its coverage
// says partial, and a reading after the page became important brings the rest.

// lessTTL is how long a page's answer holds, lessRetry how long none does.
const (
	lessTTL   = 10 * time.Minute
	lessRetry = time.Minute
	lessMax   = 50_000 // pages remembered
)

type lessAnswer struct {
	less, known bool
	until       time.Time
}

// lessCache remembers which pages are less important.
type lessCache struct {
	mu sync.Mutex
	m  map[int64]lessAnswer
}

// lessImportant reports whether less is to be read of t's page. known is
// false when the database didn't tell: everything is read then, but nothing
// is taken to have been left out by mistake.
func (d *Deps) lessImportant(ctx context.Context, t *taskv1.Task, page int64) (less, known bool) {
	l := d.Cfg.Crawler.LessImportant
	if l.OldPostComments <= 0 && l.MinReplies <= 0 || t.Hot || t.Lane == taskv1.Lane_LANE_P0 {
		return false, true
	}
	if d.DB == nil || page == 0 {
		return false, false
	}
	now := time.Now()
	d.less.mu.Lock()
	a, ok := d.less.m[page]
	d.less.mu.Unlock()
	if ok && now.Before(a.until) {
		return a.less, a.known
	}
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	less, err := store.LessImportant(qctx, d.DB, page)
	cancel()
	a = lessAnswer{less: less, known: true, until: now.Add(lessTTL)}
	if err != nil {
		slog.Warn("whether a page is less important is not known; everything of it is read", "err", err) // not which page
		a = lessAnswer{until: now.Add(lessRetry)}
	}
	d.less.mu.Lock()
	if d.less.m == nil || len(d.less.m) >= lessMax {
		d.less.m = map[int64]lessAnswer{}
	}
	d.less.m[page] = a
	d.less.mu.Unlock()
	return a.less, a.known
}

// topComments returns how many comments t, which hasn't begun, reads of its
// post: 0 for all. It is the top ones when the post is old already as it is
// read for the first time; one that was read before, or whose reading lost a
// reply thread, is read whole as ever.
func (d *Deps) topComments(ctx context.Context, t *taskv1.Task, sc *taskv1.PostScope) int64 {
	l := d.Cfg.Crawler.LessImportant
	if l.OldPostComments <= 0 || t.Mode != fbv1.CrawlMode_CRAWL_MODE_FULL || sc.PostCreatedAt == nil ||
		d.now().Sub(sc.PostCreatedAt.AsTime()) < l.OldPostAge {
		return 0
	}
	if less, _ := d.lessImportant(ctx, t, sc.PageId); !less {
		return 0
	}
	if pc, ok := d.Ckpt.GetPost(ctx, sc.PostId); ok && pc.ReadToEnd() && !pc.TopOnly || d.Ckpt.Incomplete(ctx, sc.PostId) != "" {
		return 0
	}
	return l.OldPostComments
}

// smallThread reports whether a reply thread has too few replies to be read.
func (d *Deps) smallThread(ctx context.Context, t *taskv1.Task, page, replies int64) bool {
	if replies >= d.Cfg.Crawler.LessImportant.MinReplies {
		return false
	}
	less, _ := d.lessImportant(ctx, t, page)
	return less
}

// threadsLeftOut records on the post that t, one of its threads, leaves out n
// short ones: itself, or some below it.
func (d *Deps) threadsLeftOut(ctx context.Context, t *taskv1.Task, n int) {
	if n == 0 {
		return
	}
	leftOut("threads_small", n)
	post := t.GetThread().GetPostId()
	err := d.Ckpt.MarkLeftOut(ctx, post)
	if d.Cfg.Contract.PublishesCoverage() {
		err = errors.Join(err, d.Jobs.CapPost(ctx, t.JobId, post))
	}
	if err != nil {
		slog.Warn("thread: that replies were left out is not recorded", "job", t.JobId, "err", err)
	}
}

// leftByThreads reports whether threadsLeftOut marked t's post. A whole
// reading that leaves nothing out takes the mark off as it ends.
func (d *Deps) leftByThreads(ctx context.Context, t *taskv1.Task, whole bool) bool {
	post := t.GetPost()
	if !d.Ckpt.LeftOut(ctx, post.PostId) {
		return false
	}
	if less, known := d.lessImportant(ctx, t, post.PageId); !whole || less || !known {
		return true
	}
	_ = d.Ckpt.ClearLeftOut(ctx, post.PostId)
	return false
}

func leftOut(what string, n int) {
	if n > 0 {
		metrics.LeftOut.WithLabelValues(what).Add(float64(n))
	}
}
