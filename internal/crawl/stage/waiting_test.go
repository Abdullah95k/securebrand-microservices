package stage

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/configs"
	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbtest"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// The task that waits reads the post as the last one that asked for it would
// have: with its count, and from where a read in between ended. A read that
// began before it was asked for again doesn't end it.
func TestWaitingTaskReadsForAll(t *testing.T) {
	rdb := testenv.Redis(t)
	ctx := context.Background()
	d := &Deps{Cfg: &config.Config{}, Jobs: jobs.New(rdb), Ckpt: checkpoint.New(rdb)}
	d.Cfg.Crawler.SkipReadPosts, d.Cfg.Crawler.JoinQueuedPosts = true, true
	const post = 7
	queue := func(job string, mode fbv1.CrawlMode, count int64, ago time.Duration) *taskv1.Task {
		page := task.NewPage(job, taskv1.Lane_LANE_P1, mode, "v:x", 9, "", &taskv1.Limits{IncludeComments: true})
		pt := task.NewPost(page, mode, &taskv1.PostScope{PostId: post, PageId: 9, ReportedCommentCount: count, CommentsSeen: 10,
			CommentsWatermark: timestamppb.New(time.Unix(1000, 0))})
		pt.EnqueuedAt = timestamppb.New(time.Now().Add(-ago))
		return pt
	}
	first := queue("j1", incremental, 12, 3*time.Hour)
	if by := d.joinWaiting(ctx, first, "check"); by != "" {
		t.Fatalf("joined %q", by)
	}
	if err := d.Jobs.Spawn(ctx, "j1", first.TaskId); err != nil {
		t.Fatal(err)
	}
	// Another task read the post two hours ago; an hour ago a run saw more.
	pc := checkpoint.PostCache{Reported: 13, NewestComment: 2000, ThreadsComplete: true, ReadAt: time.Now().Add(-2 * time.Hour).Unix(),
		Began: time.Now().Add(-2 * time.Hour).UnixMilli(), Covers: 13}
	if err := d.Ckpt.SetPost(ctx, post, pc); err != nil {
		t.Fatal(err)
	}
	if !d.readSince(ctx, first, first.GetPost()) {
		t.Fatal("the read since it was queued doesn't end it")
	}
	if by := d.joinWaiting(ctx, queue("j2", incremental, 16, time.Hour), "check"); by != "j1" {
		t.Fatalf("joined %q, want j1", by)
	}
	if d.readSince(ctx, first, first.GetPost()) {
		t.Fatal("ended by a read from before it was last asked for")
	}
	// The same count asked for again after the read: nothing says it is all.
	pc.Covers = 16
	if err := d.Ckpt.SetPost(ctx, post, pc); err != nil {
		t.Fatal(err)
	}
	if d.readSince(ctx, first, first.GetPost()) {
		t.Fatal("ended by a read from before it was last asked for")
	}
	// Read after it was last asked for, but by a read that began with less:
	// the rest is still to come.
	pc.Covers, pc.Began = 13, time.Now().Add(-30*time.Minute).UnixMilli()
	if err := d.Ckpt.SetPost(ctx, post, pc); err != nil {
		t.Fatal(err)
	}
	if d.readSince(ctx, first, first.GetPost()) {
		t.Fatal("ended by a read that doesn't account for the count left with it")
	}
	d.stopWaiting(ctx, first, first.GetPost(), checkpoint.State{})
	if sc := first.GetPost(); sc.ReportedCommentCount != 16 || sc.CommentsSeen != 13 || sc.CommentsWatermark.GetSeconds() != 2000 {
		t.Fatalf("it reads %+v", sc)
	}
	// Its read began: the next run's needs a task of its own.
	next := queue("j3", incremental, 17, 0)
	if by := d.joinWaiting(ctx, next, "check"); by != "" {
		t.Fatalf("joined %q, whose read had begun", by)
	}
	if err := d.Jobs.Spawn(ctx, "j3", next.TaskId); err != nil {
		t.Fatal(err)
	}
	// A task nobody added to keeps the scope it was queued with, whoever read
	// the post meanwhile.
	pc.ReadAt = time.Now().Add(time.Minute).Unix()
	if err := d.Ckpt.SetPost(ctx, post, pc); err != nil {
		t.Fatal(err)
	}
	d.stopWaiting(ctx, next, next.GetPost(), checkpoint.State{})
	if sc := next.GetPost(); sc.ReportedCommentCount != 17 || sc.CommentsSeen != 10 || sc.CommentsWatermark.GetSeconds() != 1000 {
		t.Fatalf("it reads %+v", sc)
	}
	// Its first request failed: it waits again, until it has read something.
	d.waitAgain(ctx, task.Retry(next, ""))
	if by := d.joinWaiting(ctx, queue("j4", incremental, 18, 0), "check"); by != "j3" {
		t.Fatalf("joined %q, want j3, back in its line", by)
	}
	d.stopWaiting(ctx, next, next.GetPost(), checkpoint.State{})
	d.waitAgain(ctx, task.Retry(next, "cursor"))
	if by := d.joinWaiting(ctx, queue("j5", incremental, 19, 0), "check"); by != "" {
		t.Fatalf("joined %q, which is under way", by)
	}

	// Backfill and on-demand tasks neither join nor are joined, and nothing
	// is with the switch off.
	for name, change := range map[string]func(*taskv1.Task){
		"backfill":  func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P2 },
		"on demand": func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P0 },
		"off":       func(*taskv1.Task) { d.Cfg.Crawler.JoinQueuedPosts = false },
	} {
		rdb.FlushDB(ctx)
		d.Cfg.Crawler.JoinQueuedPosts = true
		a, b := queue("a", incremental, 1, 0), queue("b", incremental, 2, 0)
		change(a)
		change(b)
		if by := d.joinWaiting(ctx, a, "check"); by != "" {
			t.Fatal(by)
		}
		if err := d.Jobs.Spawn(ctx, "a", a.TaskId); err != nil {
			t.Fatal(err)
		}
		if by := d.joinWaiting(ctx, b, "check"); by != "" {
			t.Errorf("%s: joined %q", name, by)
		}
	}
}

// freshSession gives d one new session, on an exit nothing went wrong on.
func freshSession(t *testing.T, d *Deps, env *fbtest.Env) {
	t.Helper()
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := session.LoadFingerprints(fpBytes)
	var err error
	if d.Proxies, err = proxy.New(config.Proxy{}); err != nil {
		t.Fatal(err)
	}
	if d.Pool, err = session.NewPool(session.PoolConfig{BaseURL: env.HTTP.URL, Profile: "chrome_146", IdentityRPS: 1000, IdentityBurst: 10,
		MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: 1, SessionWait: time.Minute}, d.Proxies, fps,
		func(transport.Options) (transport.Doer, error) { return transport.NewStd(10 * time.Second), nil }); err != nil {
		t.Fatal(err)
	}
}

// stageOn is what a stage needs to read env's pages, with one session.
func stageOn(t *testing.T, env *fbtest.Env) (*Deps, []string) {
	t.Helper()
	d, brokers := workerDeps(t)
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	freshSession(t, d, env)
	d.Cfg, d.Loader, d.GQL = cfg, env.Loader, env.GQL
	d.Emit = &emit.Emitter{Producer: d.Producer, HMACKey: []byte("k")}
	return d, brokers
}

// waitingStage is a post stage with one session to share, and a task for a
// post with comments.
func waitingStage(t *testing.T) (*Worker, *Deps, *taskv1.Task) {
	t.Helper()
	env := fbtest.New(t, fbtest.Options{Spec: fakefb.Spec{Seed: 5, Pages: 1, PostsPerPage: 2, MaxComments: 20}})
	d, _ := stageOn(t, env)
	w := &Worker{D: d, LeaseTTL: time.Minute, MaxAttempts: 5, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: &PostStage{D: d}}}
	page := env.World.Pages()[0]
	for _, p := range page.Posts {
		if len(p.Comments) == 0 {
			continue
		}
		root := task.NewPage("job-wait", taskv1.Lane_LANE_P1, full, "v:"+page.Vanity, page.ID, "", &taskv1.Limits{IncludeComments: true})
		return w, d, task.NewPost(root, full, &taskv1.PostScope{PostId: p.ID, PageId: page.ID, PostCreatedAt: timestamppb.New(p.CreatedAt),
			FeedbackId: parse.FeedbackID(p.ID), ReportedCommentCount: int64(len(p.Comments))})
	}
	t.Fatal("no post has comments")
	return nil, nil, nil
}

// A task that waited for its session longer than yield_after still reads:
// the time it may take counts from when it has one.
func TestWaitForASessionIsNotWork(t *testing.T) {
	w, d, pt := waitingStage(t)
	ctx := context.Background()
	d.Cfg.Crawler.YieldAfter = 700 * time.Millisecond
	id, err := d.Pool.Acquire(ctx, "direct")
	if err != nil {
		t.Fatal(err)
	}
	if by := d.joinWaiting(ctx, pt, "check"); by != "" {
		t.Fatal(by)
	}
	noted := func() bool {
		_, ok, err := d.Jobs.WaitingFor(ctx, pt.GetPost().PostId)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	go func() {
		time.Sleep(time.Second)
		if !noted() {
			t.Error("it isn't noted as waiting while it waits for a session")
		}
		d.Pool.Release(id)
	}()
	out := w.Stages[taskv1.Kind_KIND_POST].Run(ctx, pt)
	if out.Result != Done || out.Counters["comments"] == 0 {
		t.Fatalf("outcome %+v, want the comments read", out)
	}
	if noted() {
		t.Error("it is still noted as waiting though it has read the post")
	}
}

// When the crawler stops, a task that waits for a session keeps its place:
// it isn't sent to a retry topic, nothing counts against it, and the next
// crawler can start it at once.
func TestTaskKeepsItsPlaceWhenTheCrawlerStops(t *testing.T) {
	w, d, pt := waitingStage(t)
	ctx := context.Background()
	if err := d.Jobs.Spawn(ctx, pt.JobId, pt.TaskId); err != nil {
		t.Fatal(err)
	}
	id, err := d.Pool.Acquire(ctx, "direct")
	if err != nil {
		t.Fatal(err)
	}
	drain := make(chan struct{})
	errc := make(chan error, 1)
	go func() { errc <- w.Run(kafka.WithDrain(ctx, drain), pt) }()
	select {
	case err := <-errc:
		t.Fatalf("it didn't wait: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	stopped := time.Now()
	close(drain)
	select {
	case err := <-errc:
		if !errors.Is(err, kafka.ErrLeave) {
			t.Fatalf("%v, want ErrLeave", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it still waits though the crawler stops")
	}
	if took := time.Since(stopped); took > 2*time.Second {
		t.Errorf("it took %s to stop", took)
	}
	if st, _ := d.Jobs.Status(ctx, pt.JobId); st.Pending != 1 {
		t.Errorf("pending %d: the job must still count on it", st.Pending)
	}
	d.Pool.Release(id)
	if err := w.Run(ctx, pt); err != nil {
		t.Fatal(err)
	}
	if st, _ := d.Jobs.Status(ctx, pt.JobId); st.Counters["comments"] == 0 {
		t.Errorf("the next crawler read nothing: %+v", st)
	}
}

// A job cancelled while its task waited for a session: nothing is asked for.
func TestCancelledWhileItWaited(t *testing.T) {
	w, d, pt := waitingStage(t)
	ctx := context.Background()
	id, err := d.Pool.Acquire(ctx, "direct")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = d.Jobs.Cancel(ctx, pt.JobId)
		d.Pool.Release(id)
	}()
	defer func() {
		if id.Bootstrapped() {
			t.Error("the session loaded a page for a cancelled job")
		}
	}()
	if out := w.Stages[taskv1.Kind_KIND_POST].Run(ctx, pt); out.Result != Done || out.Counters["cancelled"] != 1 {
		t.Fatalf("outcome %+v", out)
	}
}

// A task that waits for a session keeps nobody off its post: on-demand work
// for it goes ahead, and nothing is put back in a line.
func TestWaitingTaskHoldsNoLease(t *testing.T) {
	w, d, pt := waitingStage(t)
	ctx := context.Background()
	root := task.NewPage("job-now", taskv1.Lane_LANE_P0, full, "v:x", pt.GetPost().PageId, "", &taskv1.Limits{IncludeComments: true})
	now := task.NewPost(root, full, cloneScope(pt.GetPost()))
	for _, tk := range []*taskv1.Task{pt, now} {
		if err := d.Jobs.Spawn(ctx, tk.JobId, tk.TaskId); err != nil {
			t.Fatal(err)
		}
	}
	id, err := d.Pool.Acquire(ctx, "direct")
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan string, 2)
	run := func(tk *taskv1.Task) {
		if err := w.Run(ctx, tk); err != nil {
			t.Error(err)
		}
		ended <- tk.JobId
	}
	go run(pt)
	time.Sleep(200 * time.Millisecond)
	go run(now)
	time.Sleep(200 * time.Millisecond)
	if len(ended) != 0 {
		t.Fatalf("%s didn't wait for the session", <-ended)
	}
	d.Pool.Release(id)
	if first := <-ended; first != "job-now" {
		t.Errorf("%s was read first, want the on-demand job", first)
	}
	<-ended
	for _, tk := range []*taskv1.Task{pt, now} {
		if st, err := d.Jobs.Status(ctx, tk.JobId); err != nil || st.Done != 1 || st.Counters["comments"] == 0 {
			t.Errorf("%s: %+v (%v), want its comments read", tk.JobId, st, err)
		}
	}
}

// When its session comes, another run may be reading the post: the task comes
// back later. If that was a copy of it which has ended, it ends too.
func TestStreamTakenWhileItWaited(t *testing.T) {
	w, d, pt := waitingStage(t)
	ctx := context.Background()
	if err := d.Jobs.Spawn(ctx, pt.JobId, pt.TaskId); err != nil {
		t.Fatal(err)
	}
	during := func(f func()) {
		t.Helper()
		id, err := d.Pool.Acquire(ctx, "direct")
		if err != nil {
			t.Fatal(err)
		}
		errc := make(chan error, 1)
		go func() { errc <- w.Run(ctx, pt) }()
		time.Sleep(200 * time.Millisecond)
		f()
		d.Pool.Release(id)
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	var other *checkpoint.Lease
	during(func() {
		l, ok, err := d.Ckpt.Acquire(ctx, task.ScopeKey(pt), "other", time.Minute)
		if err != nil || !ok {
			t.Fatalf("the waiting task holds the lease (%v)", err)
		}
		other = l
	})
	if _, isDone, _ := d.Ckpt.Done(ctx, pt.TaskId); isDone {
		t.Fatal("it ran beside the other run")
	}
	if st, _ := d.Jobs.Status(ctx, pt.JobId); st.Pending != 1 {
		t.Fatalf("pending %d, want the task still to come", st.Pending)
	}
	other.Release(ctx)
	during(func() {
		if err := d.Ckpt.MarkDone(ctx, pt.TaskId, checkpoint.End{Counters: map[string]int64{"comments": 1}}); err != nil {
			t.Fatal(err)
		}
	})
	if st, _ := d.Jobs.Status(ctx, pt.JobId); st.Pending != 0 || st.Counters["comments"] != 1 || st.Counters["requests"] != 0 {
		t.Errorf("status %+v, want what the copy reported and nothing read again", st)
	}
}
