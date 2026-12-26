package stage

import (
	"context"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

const (
	full        = fbv1.CrawlMode_CRAWL_MODE_FULL
	incremental = fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL
	recrawl     = fbv1.CrawlMode_CRAWL_MODE_RECRAWL
)

// A comments task queued before the post's last read has nothing left to
// bring, and ends without a session. Whatever that read may have left out,
// or can't be known to have brought, is still read.
func TestPostReadSinceItWasQueued(t *testing.T) {
	rdb := testenv.Redis(t)
	ctx := context.Background()
	d := &Deps{Cfg: &config.Config{}, Jobs: jobs.New(rdb), Ckpt: checkpoint.New(rdb)}
	d.Cfg.Crawler.SkipReadPosts = true
	queued := time.Now().Add(-time.Hour)
	ms := func(after time.Duration) int64 { return queued.Add(after).UnixMilli() }
	whole := checkpoint.PostCache{Reported: 10, ThreadsComplete: true, Began: ms(time.Minute), FullBegan: ms(time.Minute), Covers: 10}
	news := whole // the last read took only what was new
	news.FullBegan = ms(-24 * time.Hour)
	news.Covers = 12
	with := func(pc checkpoint.PostCache, change func(*checkpoint.PostCache)) *checkpoint.PostCache {
		change(&pc)
		return &pc
	}
	for i, c := range []struct {
		name     string
		cache    *checkpoint.PostCache
		mode     fbv1.CrawlMode
		reported int64
		change   func(*taskv1.Task)
		want     bool
	}{
		{name: "whole read since", cache: &whole, mode: full, reported: 14, want: true},
		{name: "whole read since, new comments asked for", cache: &whole, mode: incremental, reported: 14, want: true},
		{name: "whole read since, whole read asked for again", cache: &whole, mode: recrawl, reported: 14, want: true},
		{name: "new comments read since", cache: &news, mode: incremental, reported: 12, want: true},
		{name: "more reported than that read accounts for", cache: &news, mode: incremental, reported: 13},
		{name: "only new comments read since", cache: &news, mode: full, reported: 10},
		{name: "only new comments read since, a recrawl", cache: &news, mode: recrawl, reported: 10},
		{name: "never read", mode: full, reported: 10},
		{name: "read before", cache: with(whole, func(p *checkpoint.PostCache) { p.Began, p.FullBegan = ms(-time.Minute), ms(-time.Minute) }), mode: full, reported: 10},
		{name: "read at the same moment", cache: with(whole, func(p *checkpoint.PostCache) { p.Began, p.FullBegan = ms(time.Second), ms(time.Second) }), mode: full, reported: 10},
		{name: "a read of unknown time", cache: with(whole, func(p *checkpoint.PostCache) { p.Began, p.FullBegan = 0, 0 }), mode: incremental, reported: 10},
		{name: "cut short", cache: with(whole, func(p *checkpoint.PostCache) { p.ThreadsComplete = false }), mode: full, reported: 10},
		{name: "left something", cache: with(whole, func(p *checkpoint.PostCache) { p.Left = true }), mode: full, reported: 10},
		{name: "on demand", cache: &whole, mode: full, reported: 10, change: func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P0 }},
		{name: "backfill", cache: &whole, mode: full, reported: 10, want: true, change: func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P2 }},
		{name: "queued at an unknown time", cache: &whole, mode: full, reported: 10, change: func(t *taskv1.Task) { t.EnqueuedAt = nil }},
		{name: "a later segment", cache: &whole, mode: full, reported: 10, change: func(t *taskv1.Task) { t.Seq = 1 }},
		{name: "a retry with progress", cache: &whole, mode: full, reported: 10, change: func(t *taskv1.Task) { t.Cursor = "c" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			post := int64(100 + i)
			page := task.NewPage("job", taskv1.Lane_LANE_P1, c.mode, "v:x", 9, "", &taskv1.Limits{IncludeComments: true})
			pt := task.NewPost(page, c.mode, &taskv1.PostScope{PostId: post, PageId: 9, ReportedCommentCount: c.reported})
			pt.EnqueuedAt = timestamppb.New(queued)
			if c.change != nil {
				c.change(pt)
			}
			if c.cache != nil {
				if err := d.Ckpt.SetPost(ctx, post, *c.cache); err != nil {
					t.Fatal(err)
				}
			}
			if got := d.readSince(ctx, pt, pt.GetPost()); got != c.want {
				t.Fatalf("already read: %v, want %v", got, c.want)
			}
			pc, _ := d.Ckpt.GetPost(ctx, post)
			switch {
			case c.want && pc.Reported != max(10, c.reported):
				t.Errorf("its count (%d) is still growth for the page's next run: %d", c.reported, pc.Reported)
			case !c.want && c.cache != nil && pc != *c.cache:
				t.Errorf("the cache changed: %+v, was %+v", pc, *c.cache)
			}
			if !c.want {
				return
			}
			// The same post marked incomplete, or this task under way, is read.
			if _, err := rdb.Set(ctx, "pi:"+strconv.FormatInt(post, 10), "1", time.Minute).Result(); err != nil {
				t.Fatal(err)
			}
			if d.readSince(ctx, pt, pt.GetPost()) {
				t.Error("a post with a lost reply thread was skipped")
			}
			rdb.Del(ctx, "pi:"+strconv.FormatInt(post, 10))
			if err := d.Ckpt.Save(ctx, pt.LineageId, 0, checkpoint.State{Pages: 1, Cursor: "c"}); err != nil {
				t.Fatal(err)
			}
			if d.readSince(ctx, pt, pt.GetPost()) {
				t.Error("a task that had begun was skipped")
			}
			rdb.Del(ctx, "ckpt:"+pt.LineageId+":0")
			// The stage ends it without a session (there is no pool here).
			out := (&PostStage{D: d}).Run(ctx, pt)
			if out.Result != Done || out.Counters["posts_already_read"] != 1 || out.Counters["requests"] != 0 {
				t.Errorf("outcome %+v", out)
			}
			d.Cfg.Crawler.SkipReadPosts = false
			defer func() { d.Cfg.Crawler.SkipReadPosts = true }()
			if d.readSince(ctx, pt, pt.GetPost()) {
				t.Error("skipped with the switch off")
			}
		})
	}
}

// What a finished read says about later tasks: when it began, across its
// segments, and the count it accounts for.
func TestNoteRead(t *testing.T) {
	prev := checkpoint.PostCache{Reported: 10, Began: 5, FullBegan: 4, Covers: 10}
	for name, c := range map[string]struct {
		lane                   taskv1.Lane
		mode                   fbv1.CrawlMode
		began, seen            int64
		wantBegan, full, cover int64
	}{
		"whole":                     {taskv1.Lane_LANE_P1, full, 100, 0, 100, 100, 14},
		"new, all growth found":     {taskv1.Lane_LANE_P1, incremental, 100, 16, 100, 4, 16},
		"new, count behind":         {taskv1.Lane_LANE_P1, incremental, 100, 12, 100, 4, 14},
		"on demand":                 {taskv1.Lane_LANE_P0, full, 100, 0, 5, 4, 10},
		"its beginning isn't known": {taskv1.Lane_LANE_P2, full, 0, 0, 5, 4, 10},
	} {
		pc := checkpoint.PostCache{Reported: 14}
		noteRead(&pc, prev, &taskv1.Task{Lane: c.lane, Mode: c.mode}, c.began, c.seen)
		if pc.Began != c.wantBegan || pc.FullBegan != c.full || pc.Covers != c.cover {
			t.Errorf("%s: began %d, whole %d, covers %d; want %d, %d, %d", name, pc.Began, pc.FullBegan, pc.Covers, c.wantBegan, c.full, c.cover)
		}
	}
	at := time.UnixMilli(1_700_000_000_123)
	if got := began(&taskv1.PostScope{ReadBegan: timestamppb.New(at)}, checkpoint.State{Began: 7}); got != at.UnixMilli() {
		t.Errorf("a later segment's read began at %d, want its first segment's %d", got, at.UnixMilli())
	}
	if got := began(&taskv1.PostScope{}, checkpoint.State{Began: 7}); got != 7 {
		t.Errorf("a first segment's read began at %d, want 7", got)
	}
}
