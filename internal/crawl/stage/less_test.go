package stage

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbtest"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// lessEnv is a less important page with a post of 80 comments, three of which
// have replies: 2, 3 and 6.
type lessEnv struct {
	*Deps
	t     *testing.T
	world *fakefb.World
	page  *fakefb.Page
	post  *fakefb.Post
	jobs  int
}

func newLessEnv(t *testing.T, age time.Duration) *lessEnv {
	t.Helper()
	env := fbtest.New(t, fbtest.Options{Spec: fakefb.Spec{Seed: 5, Pages: 1, PostsPerPage: 1, MaxComments: 1}})
	d, _ := stageOn(t, env)
	d.DB = testenv.Postgres(t)
	d.Cfg.Crawler.LessImportant = config.LessImportant{OldPostComments: 50, OldPostAge: 168 * time.Hour, MinReplies: 4}
	d.Cfg.Contract.Enabled, d.Cfg.Contract.Coverage = true, true
	e := &lessEnv{Deps: d, t: t, world: env.World, page: env.World.Pages()[0]}
	e.post = e.page.Posts[0]
	e.post.CreatedAt = time.Now().Add(-age)
	if err := env.World.AddComments(e.post.ID, 80-len(e.post.Comments)); err != nil {
		t.Fatal(err)
	}
	for i, c := range e.post.Comments {
		c.Replies = nil
		c.CreatedAt = e.post.CreatedAt.Add(time.Duration(i+1) * 2 * time.Minute)
	}
	for i, n := range []int{2, 3, 6} {
		if err := env.World.AddReplies(e.post.Comments[i].ID, n); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.DB.Exec(context.Background(), `INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, posts_per_day)
		VALUES ('v:p', $1, 10800, now(), 0.5)`, e.page.ID); err != nil {
		t.Fatal(err)
	}
	return e
}

// set changes the page's entry, and has the crawler look at it again.
func (e *lessEnv) set(what string) {
	e.t.Helper()
	if _, err := e.DB.Exec(context.Background(), `UPDATE page_schedule SET `+what); err != nil {
		e.t.Fatal(err)
	}
	e.less.m = nil
}

func (e *lessEnv) task(lane taskv1.Lane, mode fbv1.CrawlMode) *taskv1.Task {
	e.jobs++
	root := task.NewPage("less-"+string(rune('a'+e.jobs)), lane, mode, "v:p", e.page.ID, "", &taskv1.Limits{IncludeComments: true, IncludeReplies: true})
	sc := &taskv1.PostScope{PostId: e.post.ID, PageId: e.page.ID, PostCreatedAt: timestamppb.New(e.post.CreatedAt),
		FeedbackId: parse.FeedbackID(e.post.ID), ReportedCommentCount: 91}
	if mode == incremental {
		sc.CommentsSeen, sc.CommentsWatermark = 91, timestamppb.New(e.post.Comments[79].CreatedAt)
	}
	return task.NewPost(root, mode, sc)
}

// read runs t to its end and returns the comments it read and the reply
// threads it asks for.
func (e *lessEnv) read(t *taskv1.Task) (comments, threads int64) {
	e.t.Helper()
	ctx := context.Background()
	if _, err := e.Jobs.SetPost(ctx, t.JobId, e.post.ID, e.post.CreatedAt.Unix(), 91, jobs.PostPending); err != nil {
		e.t.Fatal(err)
	}
	for range 10 {
		out := (&PostStage{D: e.Deps}).Run(ctx, t)
		comments += out.Counters["comments"]
		threads += out.Counters["threads_spawned"]
		switch out.Result {
		case Done:
			return comments, threads
		case Continue:
			t = out.Next
		default:
			e.t.Fatalf("%+v", out)
		}
	}
	e.t.Fatal("the reading doesn't end")
	return 0, 0
}

func (e *lessEnv) want(when string, t *taskv1.Task, comments, threads int64, state string, left bool) {
	e.t.Helper()
	c, th := e.read(t)
	if c != comments || th != threads {
		e.t.Errorf("%s: %d comments and %d reply threads, want %d and %d", when, c, th, comments, threads)
	}
	ps, err := e.Jobs.Posts(context.Background(), t.JobId)
	if err != nil || len(ps) != 1 || ps[0].State != state {
		e.t.Errorf("%s: %+v (%v), want %s", when, ps, err, state)
	}
	if pc, _ := e.Ckpt.GetPost(context.Background(), e.post.ID); pc.LeftOut != left {
		e.t.Errorf("%s: something was left out: %v, want %v", when, pc.LeftOut, left)
	}
}

// A post that is old already when it is read for the first time gives its top
// 50 comments and no reply threads, and the other copies of its task end
// without a request. Once the page is important, it is read whole.
func TestTopCommentsOfOldPosts(t *testing.T) {
	e := newLessEnv(t, 30*24*time.Hour)
	p2 := taskv1.Lane_LANE_P2
	queued := func() *taskv1.Task {
		pt := e.task(p2, full)
		pt.EnqueuedAt = timestamppb.New(time.Now().Add(-time.Hour))
		return pt
	}
	first, second, third := queued(), queued(), queued()
	e.want("first reading", first, 50, 0, jobs.PostCapped, true)
	if c, _ := e.read(second); c != 0 {
		t.Errorf("another copy of the task read %d comments", c)
	}
	e.want("a later one", e.task(p2, full), 50, 0, jobs.PostCapped, true)
	e.set("important = true")
	e.want("a copy, now that the page is important", third, 80, 3, jobs.PostComplete, false)
	// Read whole once, it stays so.
	e.set("important = false")
	e.Cfg.Crawler.LessImportant.MinReplies = 0
	e.want("read whole before", e.task(p2, full), 80, 3, jobs.PostComplete, false)
}

// The 50 are counted over all segments of the reading.
func TestTopCommentsInSegments(t *testing.T) {
	e := newLessEnv(t, 30*24*time.Hour)
	e.Cfg.Crawler.YieldPages = 1
	e.want("one answer a segment", e.task(taskv1.Lane_LANE_P2, full), 50, 0, jobs.PostCapped, true)
}

// Of a newer post every comment is read, and of its reply threads those with
// four replies or more. The others come once the page is important.
func TestShortReplyThreads(t *testing.T) {
	e := newLessEnv(t, 2*24*time.Hour)
	p1 := taskv1.Lane_LANE_P1
	e.want("first reading", e.task(p1, full), 80, 1, jobs.PostCapped, true)
	e.want("what is new, of which there is none", e.task(p1, incremental), 25, 0, jobs.PostCapped, true)
	e.set("score_tier = 'hot'")
	e.want("what is new, now that the page is hot", e.task(p1, incremental), 80, 3, jobs.PostComplete, false)

	// One queued before ends without a request, unless it was read already.
	e.set("score_tier = 'warm'")
	thread := task.NewThread(e.task(p1, full), full, &taskv1.ThreadScope{PostId: e.post.ID, PageId: e.page.ID, CommentId: 1, ReportedReplyCount: 3})
	if out := (&ThreadStage{D: e.Deps}).Run(context.Background(), thread); out.Result != Done || out.Counters["requests"] != 0 {
		t.Errorf("a short thread queued before: %+v", out)
	}
	if err := e.Ckpt.ClearLeftOut(context.Background(), e.post.ID); err != nil {
		t.Fatal(err)
	}
	for _, c := range e.post.Comments[:3] {
		if err := e.Ckpt.SetThread(context.Background(), c.ID, int64(len(c.Replies))); err != nil {
			t.Fatal(err)
		}
	}
	e.want("its short threads were read before", e.task(p1, recrawl), 80, 1, jobs.PostComplete, false)
}

// A short thread below another reply thread, or one that was queued before,
// marks its post: it too comes once the page is important, and the threads
// that were read are asked for again to get at it.
func TestShortThreadsBelowThreads(t *testing.T) {
	e := newLessEnv(t, 2*24*time.Hour)
	e.Cfg.Crawler.SkipReadThreads = true
	ctx, p1 := context.Background(), taskv1.Lane_LANE_P1
	for _, c := range e.post.Comments[:2] {
		c.Replies = nil
	}
	long := e.post.Comments[2]
	if err := e.world.AddReplies(long.Replies[5].ID, 2); err != nil {
		t.Fatal(err)
	}
	first := e.task(p1, full)
	e.want("first reading", first, 80, 1, jobs.PostComplete, false)
	thread := func(job *taskv1.Task, replies int64) Outcome {
		return (&ThreadStage{D: e.Deps}).Run(ctx, task.NewThread(job, full, &taskv1.ThreadScope{PostId: e.post.ID, PageId: e.page.ID,
			PostCreatedAt: timestamppb.New(e.post.CreatedAt), CommentId: long.ID, RootCommentId: long.ID, Depth: 1,
			FeedbackId:     base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "feedback:%d_%d", e.post.ID, long.ID)),
			ExpansionToken: base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "exp:%d", long.ID)), ReportedReplyCount: replies}))
	}
	if out := thread(first, 8); out.Result != Done || out.Counters["replies"] != 6 || out.Counters["threads_spawned"] != 0 {
		t.Fatalf("the long thread: %+v", out)
	}
	if ps, err := e.Jobs.Posts(ctx, first.JobId); err != nil || ps[0].State != jobs.PostCapped {
		t.Errorf("the post's state is %+v (%v), want capped", ps, err)
	}
	e.want("read whole again", e.task(p1, recrawl), 80, 0, jobs.PostCapped, true)
	e.set("important = true")
	again := e.task(p1, incremental)
	e.want("now that the page is important", again, 80, 1, jobs.PostComplete, false)
	if out := thread(again, 8); out.Counters["threads_spawned"] != 1 {
		t.Errorf("the long thread, now that the page is important: %+v", out)
	}
	e.want("and once more", e.task(p1, recrawl), 80, 0, jobs.PostComplete, false)
	// One that waited in the queue, as its page is less important again.
	e.set("important = false")
	if out := thread(again, 2); out.Result != Done || out.Counters["requests"] != 0 || !e.Ckpt.LeftOut(ctx, e.post.ID) {
		t.Errorf("a short thread queued before: %+v", out)
	}
}

// Everything is read on demand, with the switches off, of every page that
// counts as important, and when nobody can tell.
func TestEverythingIsRead(t *testing.T) {
	p2 := taskv1.Lane_LANE_P2
	for name, c := range map[string]struct {
		lane   taskv1.Lane
		change func(*lessEnv)
	}{
		"on demand":       {taskv1.Lane_LANE_P0, func(*lessEnv) {}},
		"switched off":    {p2, func(e *lessEnv) { e.Cfg.Crawler.LessImportant = config.LessImportant{OldPostAge: 168 * time.Hour} }},
		"marked":          {p2, func(e *lessEnv) { e.set("important = true") }},
		"watched":         {p2, func(e *lessEnv) { e.set("hot_since = now()") }},
		"score tier hot":  {p2, func(e *lessEnv) { e.set("score_tier = 'hot'") }},
		"never scored":    {p2, func(e *lessEnv) { e.set("posts_per_day = NULL") }},
		"no longer there": {p2, func(e *lessEnv) { e.set("page_id = 1") }},
		"no database":     {p2, func(e *lessEnv) { e.DB = nil }},
	} {
		t.Run(name, func(t *testing.T) {
			e := newLessEnv(t, 30*24*time.Hour)
			c.change(e)
			e.want(name, e.task(c.lane, full), 80, 3, jobs.PostComplete, false)
		})
	}
}

// A database that fails leaves nothing out, and doesn't have posts read whole
// again that had something left out.
func TestImportanceNotKnown(t *testing.T) {
	e := newLessEnv(t, 2*24*time.Hour)
	ctx := context.Background()
	if err := e.Ckpt.SetPost(ctx, e.post.ID, checkpoint.PostCache{Reported: 80, NewestComment: time.Now().Unix(), ThreadsComplete: true,
		ReadAt: 1, FullAt: 1, LeftOut: true}); err != nil {
		t.Fatal(err)
	}
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if less, known := e.lessImportant(gone, e.task(taskv1.Lane_LANE_P1, full), e.page.ID); less || known {
		t.Errorf("less important %v, known %v", less, known)
	}
	pt, st := e.task(taskv1.Lane_LANE_P1, incremental), checkpoint.State{}
	e.readWhole(ctx, pt, pt.GetPost(), &st, map[string]int64{})
	if pt.Mode != incremental {
		t.Error("read whole though nobody knows whether its page is important")
	}
}
