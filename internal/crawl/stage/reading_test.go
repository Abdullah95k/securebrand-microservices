package stage

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
)

// bigPost is a post whose comments take many turns in the line to read, and
// the line.
type bigPost struct {
	*goneEnv
	p    *fakefb.Post
	line []*taskv1.Task
	w    *Worker

	begun    int // readings that began at the first comment
	turns    int
	requests int64
}

func newBigPost(t *testing.T) *bigPost {
	t.Helper()
	e := newGoneEnv(t, 3)
	e.Cfg.Crawler.YieldPages, e.Cfg.Crawler.YieldAfter, e.Cfg.Crawler.CommentsPageSize = 1, time.Hour, 50
	b := &bigPost{goneEnv: e, p: e.posts[0]}
	b.w = &Worker{D: e.Deps, LeaseTTL: time.Minute, MaxAttempts: 5, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: &PostStage{D: e.Deps}}}
	if err := e.fb.World.AddComments(b.p.ID, 400); err != nil {
		t.Fatal(err)
	}
	return b
}

// ask is a run of the page that wants the post read: no whole read of it has
// ended. It returns the task it queued, or the job it leaves the post to.
func (b *bigPost) ask(lane taskv1.Lane) (*taskv1.Task, string) {
	b.t.Helper()
	ctx := context.Background()
	root := b.root()
	root.Lane = lane
	pt := task.NewPost(root, full, &taskv1.PostScope{PostId: b.p.ID, PageId: b.page.ID, PostCreatedAt: timestamppb.New(b.p.CreatedAt),
		FeedbackId: parse.FeedbackID(b.p.ID), ReportedCommentCount: int64(len(b.p.Comments))})
	pt.EnqueuedAt = timestamppb.New(b.now)
	if by := b.joinWaiting(ctx, pt, "check"); by != "" {
		return nil, by
	}
	if _, err := b.Jobs.SetPost(ctx, pt.JobId, b.p.ID, b.p.CreatedAt.Unix(), 1, jobs.PostPending); err != nil {
		b.t.Fatal(err)
	}
	if err := b.Jobs.Spawn(ctx, pt.JobId, pt.TaskId); err != nil {
		b.t.Fatal(err)
	}
	b.line = append(b.line, pt)
	return pt, ""
}

// turn gives the first in the line its turn, as the worker does: its next
// segment goes to the end.
func (b *bigPost) turn() (*taskv1.Task, Outcome) {
	b.t.Helper()
	ctx, cur := context.Background(), b.line[0]
	b.line = b.line[1:]
	out := b.stage(cur)
	b.turns++
	b.requests += out.Counters["requests"]
	if cur.Seq == 0 && out.Counters["posts_being_read"] == 0 {
		b.begun++
	}
	next := out.FollowUps
	switch out.Result {
	case Done:
	case Continue:
		next = append(next, out.Next)
	default:
		b.t.Fatalf("outcome %+v", out)
	}
	for _, n := range next {
		if err := b.Jobs.Spawn(ctx, n.JobId, n.TaskId); err != nil {
			b.t.Fatal(err)
		}
		b.line = append(b.line, n)
	}
	if _, err := b.Jobs.Done(ctx, cur.JobId, cur.TaskId, out.Counters); err != nil {
		b.t.Fatal(err)
	}
	return cur, out
}

func (b *bigPost) readAll() {
	b.t.Helper()
	for len(b.line) > 0 {
		if b.turns > 200 {
			b.t.Fatal("it doesn't end")
		}
		b.turn()
	}
}

func (b *bigPost) state(job string) string {
	b.t.Helper()
	posts, err := b.Jobs.Posts(context.Background(), job)
	if err != nil {
		b.t.Fatal(err)
	}
	i := slices.IndexFunc(posts, func(p jobs.PostState) bool { return p.PostID == b.p.ID })
	if i < 0 {
		return ""
	}
	return posts[i].State
}

func (b *bigPost) wholeEnded() bool {
	pc, ok := b.Ckpt.GetPost(context.Background(), b.p.ID)
	return ok && pc.FullAt > 0 && !pc.Left
}

const p1 = taskv1.Lane_LANE_P1

// However often its page is looked at meanwhile, a post is read once.
func TestOneReadingPerPost(t *testing.T) {
	run := func(one bool, runs int) *bigPost {
		b := newBigPost(t)
		b.Cfg.Crawler.OneReadingPerPost = one
		b.ask(p1)
		for asked := 1; len(b.line) > 0 && b.turns < 200; asked++ {
			b.turn()
			if asked < runs {
				b.ask(p1)
			}
		}
		if !b.wholeEnded() {
			t.Errorf("one reading %v, %d runs: the post was not read whole", one, runs)
		}
		return b
	}
	alone, four, before := run(true, 1), run(true, 4), run(false, 4)
	t.Logf("requests: %d for one run, %d for four, %d without the setting", alone.requests, four.requests, before.requests)
	if four.begun != 1 || four.requests != alone.requests || four.turns != alone.turns {
		t.Errorf("four runs: read %d times with %d requests in %d turns, want once with %d in %d",
			four.begun, four.requests, four.turns, alone.requests, alone.turns)
	}
	if before.begun < 2 || before.requests <= alone.requests {
		t.Errorf("without the setting it was read %d times: the test shows nothing", before.begun)
	}
	// It has ended: the next run may read the post again.
	if pt, by := four.ask(p1); pt == nil {
		t.Errorf("left to %q, which has ended", by)
	}
}

// A reading that breaks off, however it does, leaves the post to the next run.
func TestReadingBrokenOff(t *testing.T) {
	ctx := context.Background()
	for name, breaks := range map[string]func(b *bigPost, next *taskv1.Task) error{
		"its job was cancelled, or closed after its time": func(b *bigPost, next *taskv1.Task) error {
			return b.Jobs.Cancel(ctx, next.JobId)
		},
		"it was given up": func(b *bigPost, next *taskv1.Task) error {
			return b.w.deadLetter(ctx, next, "permanent", "test", nil)
		},
		"its job is no longer known": func(b *bigPost, next *taskv1.Task) error {
			defer time.Sleep(20 * time.Millisecond)
			return b.Jobs.Expire(ctx, next.JobId, time.Millisecond)
		},
	} {
		b := newBigPost(t)
		first, _ := b.ask(p1)
		b.turn()
		b.turn()
		if _, by := b.ask(p1); by != first.JobId {
			t.Fatalf("%s: left to %q before, want %q", name, by, first.JobId)
		}
		if err := breaks(b, b.line[0]); err != nil {
			t.Fatal(err)
		}
		b.line = nil
		next, by := b.ask(p1)
		if next == nil {
			t.Errorf("%s: the next run leaves the post to %q", name, by)
			continue
		}
		b.readAll()
		if !b.wholeEnded() || b.state(next.JobId) != jobs.PostComplete {
			t.Errorf("%s: the next run didn't read the post whole: %q", name, b.state(next.JobId))
		}
	}
}

// The copies that were under way before the setting: the furthest goes on,
// and the others end at their next turn.
func TestCopiesUnderWay(t *testing.T) {
	b := newBigPost(t)
	b.Cfg.Contract.Enabled, b.Cfg.Contract.Coverage = true, true
	b.Cfg.Crawler.OneReadingPerPost, b.Cfg.Crawler.JoinQueuedPosts = false, false
	b.ask(p1)
	b.turn()
	b.ask(p1)
	b.turn()
	b.turn()
	b.ask(p1)
	for range b.line {
		b.turn()
	}
	seqs := map[string]uint32{}
	furthest := b.line[0]
	for _, x := range b.line {
		seqs[x.JobId] = x.Seq
		if x.Seq > furthest.Seq {
			furthest = x
		}
	}
	if len(seqs) != 3 {
		t.Fatalf("%v under way, want three", seqs)
	}
	b.Cfg.Crawler.OneReadingPerPost, b.Cfg.Crawler.JoinQueuedPosts = true, true
	for range b.line {
		b.turn()
	}
	for range b.line {
		b.turn()
	}
	if len(b.line) != 1 || b.line[0].JobId != furthest.JobId {
		t.Fatalf("%d go on after two turns each, want only %s (they were at %v)", len(b.line), furthest.JobId, seqs)
	}
	b.readAll()
	if !b.wholeEnded() {
		t.Error("the post was not read whole")
	}
	for job := range seqs {
		read, err := b.Jobs.Reads(context.Background(), job)
		if err != nil {
			t.Fatal(err)
		}
		_, tells := read[b.p.ID]
		if own := job == furthest.JobId; tells != own || (b.state(job) == jobs.PostComplete) != own {
			t.Errorf("%s: state %q, tells of its reading %v; the reading that ended is %s's", job, b.state(job), tells, furthest.JobId)
		}
		if st, err := b.Jobs.Status(context.Background(), job); err != nil || st.Pending != 0 || st.Counters["requests"] == 0 {
			t.Errorf("%s: %+v (%v), want it to end with what it read", job, st, err)
		}
	}
}

// What is read on demand is read for the scheduled readings too, which end;
// and an on-demand task never waits for another's reading.
func TestOnDemandTakesThePost(t *testing.T) {
	b := newBigPost(t)
	slow, _ := b.ask(p1)
	b.turn()
	now, by := b.ask(taskv1.Lane_LANE_P0)
	if now == nil {
		t.Fatalf("on demand: left to %q", by)
	}
	b.line = []*taskv1.Task{b.line[1], b.line[0]}
	b.turn()
	if cur, out := b.turn(); cur.JobId != slow.JobId || out.Result != Done || out.Counters["posts_being_read"] != 1 {
		t.Errorf("the scheduled reading goes on beside it: %+v", out)
	}
	if again, by := b.ask(taskv1.Lane_LANE_P0); again == nil {
		t.Errorf("a second client's is left to %q", by)
	}
	b.readAll()
	if !b.wholeEnded() || b.state(now.JobId) != jobs.PostComplete {
		t.Errorf("read on demand: %q", b.state(now.JobId))
	}
}

// A task whose post another reads ends in the worker at once: it asks for no
// session, waits for no lease and isn't put back in a line.
func TestWorkerEndsWhatIsBeingRead(t *testing.T) {
	b := newBigPost(t)
	ctx := context.Background()
	b.Cfg.Crawler.JoinQueuedPosts = false
	b.Cfg.Crawler.OneReadingPerPost = false
	b.ask(p1)
	late, _ := b.ask(p1) // queued before it began
	b.Cfg.Crawler.OneReadingPerPost = true
	b.turn()
	lease, ok, err := b.Ckpt.Acquire(ctx, task.ScopeKey(late), "the reader", time.Minute)
	if err != nil || !ok {
		t.Fatalf("lease: %v", err)
	}
	defer lease.Release(ctx)
	id, err := b.Pool.Acquire(ctx, "direct") // the only session
	if err != nil {
		t.Fatal(err)
	}
	defer b.Pool.Release(id)
	short, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.w.Run(short, late); err != nil {
		t.Fatal(err)
	}
	st, err := b.Jobs.Status(ctx, late.JobId)
	if err != nil || st.Pending != 0 || st.Counters["posts_being_read"] != 1 || st.Counters["requests"] != 0 {
		t.Errorf("%+v (%v), want it ended without a request", st, err)
	}
	if s := b.state(late.JobId); s != jobs.PostSkipped {
		t.Errorf("the job's state of the post: %q", s)
	}
}

// A reading of what is new that has read the newest comments leaves the post
// only to a whole one: the comments it was still to read would be missed. The
// job's earlier reading keeps its state when a later one leaves the post.
func TestLeavingLosesNothing(t *testing.T) {
	b := newBigPost(t)
	ctx := context.Background()
	reading := func(mode bool, seq uint32) *taskv1.Task {
		root := b.root()
		m := incremental
		if mode {
			m = full
		}
		pt := task.NewPost(root, m, &taskv1.PostScope{PostId: b.p.ID, PageId: b.page.ID, PostCreatedAt: timestamppb.New(b.p.CreatedAt)})
		if err := b.Jobs.Spawn(ctx, pt.JobId, pt.TaskId); err != nil {
			t.Fatal(err)
		}
		return pt
	}
	some := checkpoint.State{Pages: 2}
	if cur := b.startReading(ctx, reading(false, 0), checkpoint.State{}); cur != nil {
		t.Fatalf("left to %+v", cur)
	}
	if b.beingRead(ctx, reading(false, 0), checkpoint.State{}) == nil {
		t.Error("one that has read nothing reads beside another alike")
	}
	if b.beingRead(ctx, reading(false, 0), some) != nil {
		t.Error("one that has begun leaves its older comments unread")
	}
	whole := reading(true, 0)
	if cur := b.startReading(ctx, whole, checkpoint.State{}); cur != nil {
		t.Fatalf("the whole reading is left to %+v", cur)
	}
	if b.beingRead(ctx, reading(false, 0), some) == nil {
		t.Error("one of what is new goes on beside a whole reading")
	}

	later := reading(true, 0)
	if _, err := b.Jobs.SetPost(ctx, later.JobId, b.p.ID, 1, 1, jobs.PostComplete); err != nil {
		t.Fatal(err)
	}
	if err := b.Jobs.ReadBegan(ctx, later.JobId, b.now, b.p.ID); err != nil {
		t.Fatal(err)
	}
	cur := b.beingRead(ctx, later, checkpoint.State{})
	if cur == nil || cur.Job != whole.JobId {
		t.Fatalf("left to %+v, want %s", cur, whole.JobId)
	}
	b.leaveTo(ctx, later, cur, checkpoint.State{}, map[string]int64{})
	if s := b.state(later.JobId); s != jobs.PostComplete {
		t.Errorf("the job's reading that ended is now %q", s)
	}
}
