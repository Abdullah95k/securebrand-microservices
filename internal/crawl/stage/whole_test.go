package stage

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// A first segment adopts an incomplete mark only before it has read
// anything: a retry of a pass under way keeps its own read (its saved
// cursor is that read's), and the mark waits for the next pass.
func TestRetryKeepsItsOwnPass(t *testing.T) {
	d := &Deps{Ckpt: checkpoint.New(testenv.Redis(t))}
	ctx := context.Background()
	if err := d.Ckpt.MarkIncomplete(ctx, 40); err != nil {
		t.Fatal(err)
	}
	pt := postTask("job", 40)
	pt.GetPost().CommentsWatermark = timestamppb.Now()
	c := map[string]int64{}
	d.readWhole(ctx, pt, pt.GetPost(), &checkpoint.State{Pages: 1, Cursor: "newest-first cursor"}, c)
	if pt.Mode != incremental || pt.GetPost().IncompleteMark != "" {
		t.Fatalf("a retry under way took the mark: %v %q", pt.Mode, pt.GetPost().IncompleteMark)
	}
	carried := proto.Clone(pt).(*taskv1.Task) // the checkpoint gone, the cursor on the retried task
	carried.Cursor = "newest-first cursor"
	d.readWhole(ctx, carried, carried.GetPost(), &checkpoint.State{}, c)
	if carried.Mode != incremental || carried.GetPost().IncompleteMark != "" {
		t.Fatalf("a retry carrying its cursor took the mark: %v %q", carried.Mode, carried.GetPost().IncompleteMark)
	}
	redelivered := proto.Clone(pt).(*taskv1.Task)
	var st checkpoint.State
	d.readWhole(ctx, pt, pt.GetPost(), &st, c)
	if pt.Mode != full || pt.GetPost().IncompleteMark == "" || pt.GetPost().CommentsWatermark != nil {
		t.Fatalf("a pass that hasn't begun reads the marked post whole: %v %q", pt.Mode, pt.GetPost().IncompleteMark)
	}
	// The crawler died after a page: the copy that comes again goes on with
	// the whole read whose cursor was saved.
	st.Pages, st.Cursor = 1, "whole read's cursor"
	d.readWhole(ctx, redelivered, redelivered.GetPost(), &st, c)
	if redelivered.Mode != full || redelivered.GetPost().CommentsWatermark != nil {
		t.Fatalf("a redelivered whole read became %v, watermark %v", redelivered.Mode, redelivered.GetPost().CommentsWatermark)
	}
	if len(c) != 0 {
		t.Fatalf("a marked post is not an unfinished one: %v", c)
	}
}

// With some of a post's comments stored and the rest of its read lost in a
// queue, a read of what is new would never bring the older ones: until a
// whole read has ended, every scheduled one is whole.
func TestHalfReadPostIsReadWhole(t *testing.T) {
	d := &Deps{Ckpt: checkpoint.New(testenv.Redis(t))}
	ctx := context.Background()
	now := time.Now().Unix()
	quick := checkpoint.PostCache{Reported: 9, NewestComment: now, ThreadsComplete: true, ReadAt: now, Left: true}
	ended := quick
	ended.FullAt = now
	for i, c := range []struct {
		name   string
		cache  *checkpoint.PostCache
		mode   fbv1.CrawlMode
		st     checkpoint.State
		change func(*taskv1.Task)
		want   fbv1.CrawlMode
		n      int64
	}{
		{name: "no read ended", mode: incremental, want: full, n: 1},
		{name: "only reads of what is new ended", cache: &quick, mode: incremental, want: full, n: 1},
		{name: "in the backfill lane", mode: incremental, want: full, n: 1, change: func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P2 }},
		{name: "read whole before", cache: &ended, mode: incremental, want: incremental},
		{name: "on demand", mode: incremental, want: incremental, change: func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P0 }},
		{name: "whole anyway", mode: full, want: full},
		{name: "a recrawl", mode: recrawl, want: recrawl},
		{name: "a later segment", mode: incremental, want: incremental, change: func(t *taskv1.Task) { t.Seq = 1 }},
		{name: "a retry with progress", mode: incremental, want: incremental, st: checkpoint.State{Pages: 1, Cursor: "c"}},
		{name: "a retry carrying its cursor", mode: incremental, want: incremental, change: func(t *taskv1.Task) { t.Cursor = "c" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			post := int64(200 + i)
			if c.cache != nil {
				if err := d.Ckpt.SetPost(ctx, post, *c.cache); err != nil {
					t.Fatal(err)
				}
			}
			page := task.NewPage("job", taskv1.Lane_LANE_P1, c.mode, "v:x", 9, "", &taskv1.Limits{IncludeComments: true})
			pt := task.NewPost(page, c.mode, &taskv1.PostScope{PostId: post, PageId: 9, CommentsWatermark: timestamppb.Now()})
			if c.change != nil {
				c.change(pt)
			}
			n := map[string]int64{}
			d.readWhole(ctx, pt, pt.GetPost(), &c.st, n)
			if pt.Mode != c.want || n["posts_unfinished"] != c.n || (pt.GetPost().CommentsWatermark == nil) != (c.n == 1) || c.st.Whole != (c.n == 1) {
				t.Errorf("mode %v, counted %v, watermark %v, whole %v; want %v, %d", pt.Mode, n, pt.GetPost().CommentsWatermark, c.st.Whole, c.want, c.n)
			}
		})
	}
}

// A page's run asks for the whole of a post no whole read of which ended,
// also when Facebook's count hasn't moved since a read of what is new. An
// on-demand run goes by the last read, whatever that was.
func TestRunAsksForTheWholeOfAHalfReadPost(t *testing.T) {
	d := &Deps{Cfg: &config.Config{}, Ckpt: checkpoint.New(testenv.Redis(t))}
	ctx := context.Background()
	ps := &PageStage{D: d}
	n := int64(9)
	post := &fbv1.Post{PostId: 300, PageId: 9, CommentCount: &n, CreatedAt: timestamppb.Now()}
	asks := func(lane taskv1.Lane) (fbv1.CrawlMode, string) {
		page := task.NewPage("job", lane, incremental, "v:x", 9, "", &taskv1.Limits{IncludeComments: true})
		pt, state := ps.commentsTask(ctx, page, incremental, post, false)
		return pt.GetMode(), state
	}
	set := func(pc checkpoint.PostCache) {
		t.Helper()
		if err := d.Ckpt.SetPost(ctx, 300, pc); err != nil {
			t.Fatal(err)
		}
	}
	pc := checkpoint.PostCache{Reported: 9, NewestComment: 1000, ThreadsComplete: true, ReadAt: 1000, Left: true}
	set(pc)
	if mode, state := asks(taskv1.Lane_LANE_P1); mode != full || state != "" {
		t.Errorf("half read: %v %q", mode, state)
	}
	if mode, state := asks(taskv1.Lane_LANE_P0); mode != 0 || state != jobs.PostSkipped {
		t.Errorf("half read, on demand: %v %q", mode, state)
	}
	pc.FullAt = 1000
	set(pc)
	if mode, state := asks(taskv1.Lane_LANE_P1); mode != 0 || state != jobs.PostSkipped {
		t.Errorf("read whole, count unchanged: %v %q", mode, state)
	}
	pc.Reported = 8
	set(pc)
	if mode, state := asks(taskv1.Lane_LANE_P1); mode != incremental || state != "" {
		t.Errorf("read whole, one more since: %v %q", mode, state)
	}
}
