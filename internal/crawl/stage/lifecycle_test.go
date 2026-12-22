package stage

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// stageFunc adapts a function to Stage.
type stageFunc func(context.Context, *taskv1.Task) Outcome

func (f stageFunc) Run(ctx context.Context, t *taskv1.Task) Outcome { return f(ctx, t) }

func workerDeps(t *testing.T) (*Deps, []string) {
	t.Helper()
	rdb := testenv.Redis(t)
	brokers := testenv.Kafka(t)
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	return &Deps{Producer: prod, Jobs: jobs.New(rdb), Ckpt: checkpoint.New(rdb)}, brokers
}

func postTask(job string, postID int64) *taskv1.Task {
	page := task.NewPage(job, taskv1.Lane_LANE_P1, fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, "v:brand", 9, "", &taskv1.Limits{IncludeComments: true})
	return task.NewPost(page, fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, &taskv1.PostScope{PostId: postID, PageId: 9})
}

// A dead-lettered task is done like a finished one (a redelivery or a
// parked copy is skipped), but a replay of it (fbctl dlq replay, which
// marks the record) runs again.
func TestReplayedDeadLetterRuns(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	runs := 0
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(context.Context, *taskv1.Task) Outcome {
		runs++
		if runs == 1 {
			return Outcome{Result: Fail, Reason: "doc_id rotated"}
		}
		return done(nil)
	})}}
	pt := postTask("job-replay", 5)
	if err := d.Jobs.Spawn(ctx, "job-replay", pt.TaskId); err != nil {
		t.Fatal(err)
	}
	v, err := proto.Marshal(pt)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []*kgo.Record{
		{Value: v}, // dead-lettered
		{Value: v}, // redelivered: skipped
		{Value: v, Headers: []kgo.RecordHeader{{Key: kafka.HeaderReplay, Value: []byte("1")}}}, // replayed: runs
	} {
		if err := w.Handle(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	if runs != 2 {
		t.Fatalf("ran %d time(s), want 2: the dead letter and its replay", runs)
	}
	if st, err := d.Jobs.Status(ctx, "job-replay"); err != nil || st.Pending != 0 {
		t.Fatalf("job accounting: %+v, %v", st, err)
	}
}

// A record whose kind this build doesn't know (an empty one, a newer
// producer's) is dead-lettered as received, with its own topic, instead of
// panicking on a topic name it doesn't have.
func TestUnknownKindIsDeadLetteredAsReceived(t *testing.T) {
	d, brokers := workerDeps(t)
	ctx := context.Background()
	w := &Worker{D: d, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(context.Context, *taskv1.Task) Outcome {
		t.Error("ran a task of an unknown kind")
		return done(nil)
	})}}
	const orig = "fbs.task.unknown.test"
	if err := w.Handle(ctx, &kgo.Record{Topic: orig, Key: []byte("k")}); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(d.Producer.Topic(topics.DLQ)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		for _, r := range cl.PollFetches(pctx).Records() {
			if kafka.HeaderValue(r, kafka.HeaderOrigTopic) == orig && kafka.HeaderValue(r, kafka.HeaderReason) == "no_stage" {
				cancel()
				return
			}
		}
		cancel()
	}
	t.Fatal("the record was not dead-lettered with its own topic")
}

// A second copy of a task (a redelivery while the first run still goes)
// waits for the first instead of running alongside it, where both would
// produce the next segment and every child, and so on for the whole
// stream; once the first is done, a copy is skipped.
func TestSecondCopyOfATaskWaitsForTheFirst(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	var runs atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(context.Context, *taskv1.Task) Outcome {
		if runs.Add(1) == 1 {
			close(started)
			<-release
		}
		return done(nil)
	})}}
	pt := postTask("job-copies", 6)
	if err := d.Jobs.Spawn(ctx, "job-copies", pt.TaskId); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Run(ctx, proto.Clone(pt).(*taskv1.Task)) }()
	<-started
	if err := w.Run(ctx, proto.Clone(pt).(*taskv1.Task)); err != nil { // parked for later
		t.Fatal(err)
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("two copies ran together (%d runs)", n)
	}
	close(release)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if err := w.Run(ctx, proto.Clone(pt).(*taskv1.Task)); err != nil {
		t.Fatal(err)
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("a copy ran after the task was done (%d runs)", n)
	}
}

// A crawler that stops makes a task yield; when it dies before the next
// segment is sent, the redelivered task may read the rest of the stream
// itself. The segment the first run announced never comes then: the job must
// not wait for it, and a copy that comes after all is skipped.
func TestJobEndsWithoutASegmentNeverSent(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	const job = "job-unsent"
	runs := 0
	dying, die := context.WithCancel(ctx)
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(_ context.Context, tk *taskv1.Task) Outcome {
		if runs++; runs > 1 {
			return done(map[string]int64{"comments": 3})
		}
		next := task.Continuation(tk, "")
		// It died between announcing the segment and sending it.
		if err := d.Ckpt.Announce(ctx, tk.TaskId, next.TaskId); err != nil {
			t.Error(err)
		}
		if err := d.Jobs.Spawn(ctx, job, next.TaskId); err != nil {
			t.Error(err)
		}
		die()
		return Outcome{Result: Continue, Next: next}
	})}}
	pt := postTask(job, 6)
	if err := d.Jobs.Spawn(ctx, job, pt.TaskId); err != nil {
		t.Fatal(err)
	}
	if err := w.Run(dying, proto.Clone(pt).(*taskv1.Task)); err == nil {
		t.Fatal("the first run did not die")
	}
	if st, _ := d.Jobs.Status(ctx, job); st.Pending != 2 {
		t.Fatalf("after the crash: %+v, want the task and its next segment pending", st)
	}
	for _, tk := range []*taskv1.Task{pt, pt, task.Continuation(pt, "")} { // redelivered, twice; the segment came after all
		if err := w.Run(ctx, proto.Clone(tk).(*taskv1.Task)); err != nil {
			t.Fatal(err)
		}
	}
	if st, err := d.Jobs.Status(ctx, job); err != nil || st.Pending != 0 || st.Counters["comments"] != 3 || runs != 2 {
		t.Fatalf("job: %+v, %v after %d runs; want nothing pending, 3 comments, 2 runs", st, err, runs)
	}
}

// A task dead-lettered after it closed the segment an earlier run had
// announced: replayed on purpose, it may yield, and that segment runs.
func TestReplayRunsTheSegmentItClosed(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	const job = "job-replay-next"
	var ran []uint32
	fail := true
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(_ context.Context, tk *taskv1.Task) Outcome {
		ran = append(ran, tk.Seq)
		switch {
		case fail:
			return Outcome{Result: Fail, Reason: "test"}
		case tk.Seq == 0:
			return Outcome{Result: Continue, Next: task.Continuation(tk, "c")}
		}
		return done(nil)
	})}}
	pt := postTask(job, 9)
	next := task.Continuation(pt, "c")
	if err := d.Ckpt.Announce(ctx, pt.TaskId, next.TaskId); err != nil { // by a run that died
		t.Fatal(err)
	}
	if err := d.Jobs.Spawn(ctx, job, pt.TaskId, next.TaskId); err != nil {
		t.Fatal(err)
	}
	if err := w.Run(ctx, proto.Clone(pt).(*taskv1.Task)); err != nil {
		t.Fatal(err)
	}
	if st, err := d.Jobs.Status(ctx, job); err != nil || st.Pending != 0 {
		t.Fatalf("after the dead letter: %+v, %v; want nothing pending", st, err)
	}
	fail = false
	value, err := proto.Marshal(pt)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Handle(ctx, &kgo.Record{Value: value, Headers: []kgo.RecordHeader{{Key: kafka.HeaderReplay, Value: []byte("1")}}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Run(ctx, next); err != nil {
		t.Fatal(err)
	}
	if want := []uint32{0, 0, 1}; !slices.Equal(ran, want) {
		t.Fatalf("segments run %v, want %v", ran, want)
	}
}

// A task that yields leaves the job waiting for its next segment, which it
// records.
func TestYieldKeepsTheJobOpen(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	const job = "job-yield"
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(_ context.Context, tk *taskv1.Task) Outcome {
		if tk.Seq == 0 {
			return Outcome{Result: Continue, Next: task.Continuation(tk, "c"), Counters: map[string]int64{"comments": 2}}
		}
		return done(map[string]int64{"comments": 1})
	})}}
	pt := postTask(job, 8)
	if err := d.Jobs.Spawn(ctx, job, pt.TaskId); err != nil {
		t.Fatal(err)
	}
	for i, tk := range []*taskv1.Task{pt, pt, task.Continuation(pt, "c")} { // the second is a redelivery
		if err := w.Run(ctx, proto.Clone(tk).(*taskv1.Task)); err != nil {
			t.Fatal(err)
		}
		want := []struct{ pending, comments int64 }{{1, 2}, {1, 2}, {0, 3}}[i]
		if st, err := d.Jobs.Status(ctx, job); err != nil || st.Pending != want.pending || st.Counters["comments"] != want.comments {
			t.Fatalf("run %d: %+v, %v; want %+v", i, st, err, want)
		}
	}
	// Recorded, in case it had died before sending it.
	if next, err := d.Ckpt.Announced(ctx, pt.TaskId); err != nil || next != task.Continuation(pt, "c").TaskId {
		t.Fatalf("announced segment %q, %v", next, err)
	}
}

// A crash between a task's done mark and its report: the redelivered copy
// reports what the task counted, once.
func TestCountsSurviveACrashAtTheEnd(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	const job = "job-counts"
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{taskv1.Kind_KIND_POST: stageFunc(func(context.Context, *taskv1.Task) Outcome {
		t.Error("a done task ran again")
		return done(nil)
	})}}
	pt := postTask(job, 7)
	if err := d.Jobs.Spawn(ctx, job, pt.TaskId); err != nil {
		t.Fatal(err)
	}
	if err := d.Ckpt.MarkDone(ctx, pt.TaskId, checkpoint.End{Counters: map[string]int64{"comments": 3}}); err != nil { // and died here
		t.Fatal(err)
	}
	for range 2 {
		if err := w.Run(ctx, proto.Clone(pt).(*taskv1.Task)); err != nil {
			t.Fatal(err)
		}
		if st, err := d.Jobs.Status(ctx, job); err != nil || st.Pending != 0 || st.Counters["comments"] != 3 {
			t.Fatalf("job: %+v, %v; want nothing pending and 3 comments", st, err)
		}
	}
	if e, isDone, err := d.Ckpt.Done(ctx, pt.TaskId); err != nil || !isDone || len(e.Counters) != 0 {
		t.Fatalf("done mark after the report: %+v %v %v", e, isDone, err)
	}
}

// Reply threads, post continuations and first segments that read something
// mark their post when a cancel stops them, so its next pass reads it whole;
// a post whose pass never began keeps its state.
func TestCancelMarksPostsLeftUnread(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	cutShort := stageFunc(func(context.Context, *taskv1.Task) Outcome { return done(map[string]int64{"cancelled": 1}) })
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{
		taskv1.Kind_KIND_POST: cutShort, taskv1.Kind_KIND_THREAD: cutShort}}
	if err := d.Jobs.Cancel(ctx, "job-cancelled"); err != nil {
		t.Fatal(err)
	}
	notBegun := postTask("job-cancelled", 31)
	continuation := task.Continuation(postTask("job-cancelled", 32), "cursor")
	thread := task.NewThread(postTask("job-cancelled", 33), fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL,
		&taskv1.ThreadScope{PostId: 33, PageId: 9, CommentId: 1})
	stopped := postTask("job-running", 34) // its job not cancelled: the stage stops on a cancel
	stopped.Cursor = "read a page"
	retried := postTask("job-cancelled", 35) // a first segment retried after it read a page
	if err := d.Ckpt.Save(ctx, retried.LineageId, 0, checkpoint.State{Pages: 1, Cursor: "c"}); err != nil {
		t.Fatal(err)
	}
	stoppedEarly := postTask("job-running", 36) // stopped before reading anything
	for _, tk := range []*taskv1.Task{notBegun, continuation, thread, stopped, retried, stoppedEarly} {
		if err := w.Run(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}
	for post, want := range map[int64]bool{31: false, 32: true, 33: true, 34: true, 35: true, 36: false} {
		if got := d.Ckpt.Incomplete(ctx, post) != ""; got != want {
			t.Errorf("post %d marked %v, want %v", post, got, want)
		}
	}
}

// Tasks of an erased page stop before their stage runs (backlog, retries,
// continuations, threads queued before the erasure).
func TestErasedPageTasksDoNotRun(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	d.Suppression = gdpr.NewSuppression(nil)
	d.Suppression.Add(nil, 9)
	ran := stageFunc(func(context.Context, *taskv1.Task) Outcome {
		t.Error("a task of an erased page ran")
		return done(nil)
	})
	w := &Worker{D: d, LeaseTTL: time.Minute, Stages: map[taskv1.Kind]Stage{
		taskv1.Kind_KIND_PAGE: ran, taskv1.Kind_KIND_POST: ran, taskv1.Kind_KIND_THREAD: ran}}
	pt := postTask("job-erased", 1)
	page := task.NewPage("job-erased", taskv1.Lane_LANE_P1, fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, "v:brand", 9, "", nil)
	thread := task.NewThread(pt, fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, &taskv1.ThreadScope{PostId: 1, PageId: 9, CommentId: 2})
	for _, tk := range []*taskv1.Task{page, pt, task.Continuation(pt, "c"), thread} {
		if err := d.Jobs.Spawn(ctx, "job-erased", tk.TaskId); err != nil {
			t.Fatal(err)
		}
		if err := w.Run(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}
	if st, err := d.Jobs.Status(ctx, "job-erased"); err != nil || st.Pending != 0 || st.Counters["pages_suppressed"] != 4 {
		t.Fatalf("job accounting: %+v, %v", st, err)
	}
}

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
	d.adoptIncomplete(ctx, pt, pt.GetPost(), checkpoint.State{Pages: 1, Cursor: "newest-first cursor"})
	if pt.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || pt.GetPost().IncompleteMark != "" {
		t.Fatalf("a retry under way took the mark: %v %q", pt.Mode, pt.GetPost().IncompleteMark)
	}
	carried := proto.Clone(pt).(*taskv1.Task) // the checkpoint gone, the cursor on the retried task
	carried.Cursor = "newest-first cursor"
	d.adoptIncomplete(ctx, carried, carried.GetPost(), checkpoint.State{})
	if carried.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || carried.GetPost().IncompleteMark != "" {
		t.Fatalf("a retry carrying its cursor took the mark: %v %q", carried.Mode, carried.GetPost().IncompleteMark)
	}
	d.adoptIncomplete(ctx, pt, pt.GetPost(), checkpoint.State{})
	if pt.Mode != fbv1.CrawlMode_CRAWL_MODE_FULL || pt.GetPost().IncompleteMark == "" || pt.GetPost().CommentsWatermark != nil {
		t.Fatalf("a pass that hasn't begun reads the marked post whole: %v %q", pt.Mode, pt.GetPost().IncompleteMark)
	}
}
