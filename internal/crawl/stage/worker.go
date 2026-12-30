package stage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Worker runs stage tasks consumed from Kafka. It owns the generic task
// lifecycle: duplicate suppression, cancellation, stream leases, retries
// with escalating delay, the dead letter queue and job accounting.
type Worker struct {
	D      *Deps
	Stages map[taskv1.Kind]Stage
	// MaxAttempts bounds the retries since a task last advanced its
	// checkpoint (Task.stalls): a stream that moves forward between rate
	// limits is not dead-lettered for them.
	MaxAttempts uint32
	// MaxTotalAttempts bounds every retry of a task, progress or not
	// (Task.attempt); 0 means 10 × MaxAttempts.
	MaxTotalAttempts uint32
	// MaxWaits bounds the retries spent waiting for proxy exits
	// (Task.waits), which count toward neither of the above; 0 means
	// defaultMaxWaits.
	MaxWaits uint32
	LeaseTTL time.Duration
}

var stageNames = map[taskv1.Kind]string{
	taskv1.Kind_KIND_PAGE: "page", taskv1.Kind_KIND_POST: "post", taskv1.Kind_KIND_THREAD: "thread",
	taskv1.Kind_KIND_SEARCH: "search", taskv1.Kind_KIND_CHECK: "check",
}

// Handle implements kafka.Handler.
func (w *Worker) Handle(ctx context.Context, rec *kgo.Record) error {
	var t taskv1.Task
	if err := proto.Unmarshal(rec.Value, &t); err != nil {
		return w.deadLetterRaw(ctx, rec, "undecodable", err.Error())
	}
	if _, ok := w.Stages[t.Kind]; !ok {
		// Dead-lettered as received: a kind this build doesn't know (an
		// empty record, a newer producer) has no topic name of its own.
		return w.deadLetterRaw(ctx, rec, "no_stage", "no stage for kind "+t.Kind.String())
	}
	if kafka.HeaderValue(rec, kafka.HeaderReplay) != "" {
		// A dead letter replayed on purpose (fbctl dlq replay): it ended
		// without finishing, so it runs again instead of being skipped as
		// done.
		if err := w.D.Ckpt.ClearDone(ctx, t.TaskId); err != nil {
			return err
		}
	}
	return w.Run(ctx, &t)
}

// Run processes one decoded task (exported for tests and tools).
func (w *Worker) Run(ctx context.Context, t *taskv1.Task) error {
	d := w.D
	name := stageNames[t.Kind]
	lane := topics.LaneName(t.Lane)
	st, ok := w.Stages[t.Kind]
	if !ok {
		return fmt.Errorf("stage: no stage for kind %v", t.Kind)
	}
	// Tasks queued before their page was erased (backlog, retries,
	// continuations, threads) stop before anything is requested. A page task
	// whose page id isn't known yet is checked by its stage once resolved.
	if d.pageErased(scopePage(t)) {
		metrics.Tasks.WithLabelValues(name, lane, "suppressed").Inc()
		return w.finish(ctx, t, map[string]int64{"pages_suppressed": 1})
	}
	if d.Jobs.Cancelled(ctx, t.JobId) {
		metrics.Tasks.WithLabelValues(name, lane, "cancelled").Inc()
		// What the task left unread makes the post's next pass read it
		// whole; a post whose pass never began keeps its last state.
		if w.begun(ctx, t) {
			w.markIncomplete(ctx, t)
		}
		return w.finish(ctx, t, map[string]int64{"cancelled": 1})
	}
	if end, isDone, err := d.Ckpt.Done(ctx, t.TaskId); err != nil {
		return err
	} else if isDone {
		return w.report(ctx, t, end)
	}
	// Another task is reading the post: this one ends, instead of coming back
	// every 30 seconds until the post is free, only to read it all again.
	if d.beingRead(ctx, t, checkpoint.State{}) != nil {
		st, _, err := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
		if err != nil {
			return err
		}
		if cur := d.beingRead(ctx, t, st); cur != nil {
			metrics.Tasks.WithLabelValues(name, lane, "being_read").Inc()
			c := map[string]int64{}
			st.Resume(c)
			return w.finish(ctx, t, d.leaveTo(ctx, t, cur, st, c))
		}
	}
	// The owner is this run: another copy of the same task (a redelivery
	// while this run still goes, a record produced twice) waits for it
	// instead of running alongside it, where both would produce the next
	// segment and every child twice, and so on for the rest of the stream.
	lease := &hold{ckpt: d.Ckpt, scope: task.ScopeKey(t), task: t.TaskId, owner: t.LineageId + "/" + uuid.NewString(), ttl: w.LeaseTTL}
	if ok, err := lease.take(ctx); err != nil {
		return err
	} else if !ok {
		return w.busy(ctx, t)
	}

	// The checkpoint before the run tells whether a run that failed still
	// moved its stream forward.
	before, _, beforeErr := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	start := time.Now()
	out := w.runStage(ctx, st, t, lease)
	metrics.TaskSeconds.WithLabelValues(name).Observe(time.Since(start).Seconds())

	switch out.Result {
	case Done:
		metrics.Tasks.WithLabelValues(name, lane, "done").Inc()
		if out.Counters["cancelled"] > 0 && w.begun(ctx, t) {
			w.markIncomplete(ctx, t) // cut short by a cancel
		}
		if err := d.spawn(ctx, out.FollowUps...); err != nil {
			return err
		}
		return w.finish(ctx, t, out.Counters)
	case Continue:
		metrics.Tasks.WithLabelValues(name, lane, "yield").Inc()
		if err := d.Ckpt.Announce(ctx, t.TaskId, out.Next.TaskId); err != nil {
			return err
		}
		if err := d.spawn(ctx, append([]*taskv1.Task{out.Next}, out.FollowUps...)...); err != nil {
			return err
		}
		return w.end(ctx, t, checkpoint.End{Counters: out.Counters})
	case Retry:
		next := out.Next
		after, _, afterErr := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
		next.Stalls = stallsAfter(t.Stalls, beforeErr == nil && afterErr == nil && advanced(before, after), out.Waiting)
		if out.Waiting {
			// The exits' doing, not the task's: counted apart.
			next.Attempt, next.Waits = t.Attempt, t.Waits+1
		}
		if reason := w.exhausted(next); reason != "" {
			metrics.Tasks.WithLabelValues(name, lane, "failed").Inc()
			slog.Warn("task failed after retries", "stage", name, "job", t.JobId, "task", t.TaskId,
				"attempts", next.Attempt, "stalls", next.Stalls, "reason", out.Reason)
			return w.deadLetter(ctx, t, reason, out.Reason, out.Counters)
		}
		// What the attempt spent after its last saved checkpoint: the saved
		// part resumes into the retry's counters and is reported when the
		// task finishes; the rest would be lost.
		if afterErr == nil && t.JobId != "" {
			if cost := unsaved(costCounters(out.Counters), after.Counters); len(cost) > 0 {
				if err := d.Jobs.AddCounters(ctx, t.JobId, cost); err != nil {
					slog.Debug("jobs: retry counters", "job", t.JobId, "err", err)
				}
			}
		}
		metrics.Tasks.WithLabelValues(name, lane, "retry").Inc()
		metrics.Retries.WithLabelValues(name, out.Delay, RetryReason(out.Reason)).Inc()
		slog.Debug("task retry", "stage", name, "task", t.TaskId, "attempt", next.Attempt, "stalls", next.Stalls,
			"delay", out.Delay, "reason", out.Reason)
		return w.toRetry(ctx, next, out.Delay)
	case Busy:
		return w.busy(ctx, t)
	case Leave:
		metrics.Tasks.WithLabelValues(name, lane, "left").Inc()
		return kafka.ErrLeave
	default:
		metrics.Tasks.WithLabelValues(name, lane, "failed").Inc()
		return w.deadLetter(ctx, t, "permanent", out.Reason, out.Counters)
	}
}

// costKeys are the counters a retried attempt adds to its job for the work
// its checkpoint did not save: what it cost and why it failed, not what it
// collected (the retry collects that again).
var costKeys = []string{"requests", "wire_bytes", "blocked", "soft_errors", "transport_errors", "drift"}

// unsaved returns c less what the checkpoint saved, keeping what grew.
func unsaved(c, saved map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for k, v := range c {
		if d := v - saved[k]; d > 0 {
			out[k] = d
		}
	}
	return out
}

func costCounters(c map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for _, k := range costKeys {
		if v := c[k]; v != 0 {
			out[k] = v
		}
	}
	return out
}

// advanced reports whether a stream's checkpoint moved between two loads:
// the run saved at least one page. Only saved progress counts, so a run
// whose checkpoint write failed is a stall.
func advanced(before, after checkpoint.State) bool {
	return after.Cursor != before.Cursor || after.Pages > before.Pages
}

// stallsAfter counts a retry without progress against the task, unless it
// was only waiting for proxy exits to cool down; progress resets the count.
func stallsAfter(prev uint32, progressed, waiting bool) uint32 {
	switch {
	case progressed:
		return 0
	case waiting:
		return prev
	}
	return prev + 1
}

// defaultMaxWaits is crawler.max_waits when unset: 4 hours of 30s waits.
const defaultMaxWaits = 480

// exhausted returns the dead-letter reason for a task about to be retried,
// or "" while it may retry.
func (w *Worker) exhausted(next *taskv1.Task) string {
	total := w.MaxTotalAttempts
	if total == 0 {
		total = 10 * w.MaxAttempts
	}
	switch {
	case next.Stalls >= w.MaxAttempts:
		return "max_attempts"
	case next.Attempt >= total:
		return "max_total_attempts"
	case next.Waits >= cmp.Or(w.MaxWaits, defaultMaxWaits):
		return "max_waits"
	}
	return ""
}

// runStage runs the stage, then releases the lease (before follow-on work
// is produced, so the next segment can claim it at once), also when the
// stage panics: the consumer recovers a panic, and a lease left behind
// would be kept alive forever and block its stream.
func (w *Worker) runStage(ctx context.Context, st Stage, t *taskv1.Task, lease *hold) Outcome {
	defer lease.drop(ctx)
	return st.Run(context.WithValue(ctx, holdKey{}, lease), t)
}

// busy puts off a task whose stream another run is reading, unless that was a
// copy of the task and has ended it.
func (w *Worker) busy(ctx context.Context, t *taskv1.Task) error {
	if end, isDone, err := w.D.Ckpt.Done(ctx, t.TaskId); err != nil {
		return err
	} else if isDone {
		return w.report(ctx, t, end)
	}
	metrics.Tasks.WithLabelValues(stageNames[t.Kind], topics.LaneName(t.Lane), "lease_busy").Inc()
	return w.toRetry(ctx, t, "30s")
}

// scopePage is the page a task works on (0 when not known yet).
func scopePage(t *taskv1.Task) int64 {
	switch t.Kind {
	case taskv1.Kind_KIND_PAGE:
		return t.GetPage().GetPageId()
	case taskv1.Kind_KIND_POST:
		if m := t.GetMissing(); m != nil {
			return m.PageId
		}
		return t.GetPost().GetPageId()
	case taskv1.Kind_KIND_THREAD:
		return t.GetThread().GetPageId()
	}
	return 0
}

// begun reports whether t's stream has read anything: a reply thread (its
// post's pass is done), a continuation, or a first segment retried after
// progress (it carries a cursor, or its checkpoint has one).
func (w *Worker) begun(ctx context.Context, t *taskv1.Task) bool {
	if t.Kind == taskv1.Kind_KIND_THREAD || t.Seq > 0 || t.Cursor != "" {
		return true
	}
	st, _, err := w.D.Ckpt.Load(ctx, t.LineageId, t.Seq)
	return err != nil || st.Pages > 0 || st.Cursor != ""
}

// markIncomplete marks the post whose comments t was collecting: its next
// pass reads it whole.
func (w *Worker) markIncomplete(ctx context.Context, t *taskv1.Task) {
	var post int64
	switch t.Kind {
	case taskv1.Kind_KIND_POST:
		post = t.GetPost().GetPostId()
	case taskv1.Kind_KIND_THREAD:
		post = t.GetThread().GetPostId()
	}
	if post != 0 {
		if err := w.D.Ckpt.MarkIncomplete(ctx, post); err != nil {
			slog.Warn("stage: incomplete mark not set", "post", post, "err", err)
		}
	}
}

// finish ends a task that has no next segment. An earlier run of it may have
// announced one: a stopping crawler makes its tasks yield, and it can die
// before the segment is sent. This run did the rest instead, so the job must
// not wait for that segment, which may never come.
func (w *Worker) finish(ctx context.Context, t *taskv1.Task, c map[string]int64) error {
	next, err := w.D.Ckpt.Announced(ctx, t.TaskId)
	if err != nil {
		return err
	}
	return w.end(ctx, t, checkpoint.End{Counters: c, Unsent: next})
}

// end marks a task done, then reports it to its job.
func (w *Worker) end(ctx context.Context, t *taskv1.Task, e checkpoint.End) error {
	if err := w.D.Ckpt.MarkDone(ctx, t.TaskId, e); err != nil {
		return err
	}
	return w.report(ctx, t, e)
}

// report tells the job of a task's end; again, for a copy redelivered after
// a crash, changes nothing.
func (w *Worker) report(ctx context.Context, t *taskv1.Task, e checkpoint.End) error {
	if e.Unsent != "" {
		if _, err := w.D.Jobs.Done(ctx, t.JobId, e.Unsent, nil); ignoreUnspawned(err) != nil {
			return err
		}
	}
	if _, err := w.D.Jobs.Done(ctx, t.JobId, t.TaskId, e.Counters); ignoreUnspawned(err) != nil {
		return err
	}
	if len(e.Counters) > 0 || e.Unsent != "" {
		if err := w.D.Ckpt.Reported(ctx, t.TaskId); err != nil {
			slog.Debug("worker: done mark not slimmed", "task", t.TaskId, "err", err)
		}
	}
	return nil
}

// toRetry parks t on the retry topic for delay.
func (w *Worker) toRetry(ctx context.Context, t *taskv1.Task, delay string) error {
	topic, wait := topics.Retry30s, 30*time.Second
	switch delay {
	case "5m":
		topic, wait = topics.Retry5m, 5*time.Minute
	case "1h":
		topic, wait = topics.Retry1h, time.Hour
	}
	notBefore := time.Now().Add(wait).UnixMilli()
	rec, err := w.D.Producer.Record(topic, task.ScopeKey(t), t,
		kgo.RecordHeader{Key: kafka.HeaderOrigTopic, Value: []byte(w.D.topic(t))},
		kgo.RecordHeader{Key: kafka.HeaderNotBefore, Value: []byte(strconv.FormatInt(notBefore, 10))})
	if err != nil {
		return err
	}
	return w.D.Producer.ProduceSync(ctx, rec)
}

func (w *Worker) deadLetter(ctx context.Context, t *taskv1.Task, reason, detail string, c map[string]int64) error {
	metrics.DLQ.WithLabelValues(stageNames[t.Kind], reason).Inc()
	rec, err := w.D.Producer.Record(topics.DLQ, task.ScopeKey(t), t,
		kgo.RecordHeader{Key: kafka.HeaderOrigTopic, Value: []byte(w.D.topic(t))},
		kgo.RecordHeader{Key: kafka.HeaderReason, Value: []byte(reason)},
		kgo.RecordHeader{Key: kafka.HeaderError, Value: []byte(truncate(detail, 1000))})
	if err != nil {
		return err
	}
	if err := w.D.Producer.ProduceSync(ctx, rec); err != nil {
		return err
	}
	if c == nil {
		c = map[string]int64{}
	}
	c["tasks_failed"]++
	// The post's comments are incomplete: its next pass reads it whole.
	switch t.Kind {
	case taskv1.Kind_KIND_POST:
		_ = w.D.Jobs.UpdatePostState(ctx, t.JobId, t.GetPost().GetPostId(), jobs.PostFailed)
	case taskv1.Kind_KIND_THREAD:
		_ = w.D.Jobs.UpdatePostState(ctx, t.JobId, t.GetThread().GetPostId(), jobs.PostTruncated)
	}
	w.markIncomplete(ctx, t)
	// Marked done like a finished task, so a redelivery or a parked copy is
	// skipped; a replay of the dead letter (fbctl dlq replay) carries
	// HeaderReplay, which clears the mark.
	return w.finish(ctx, t, c)
}

func (w *Worker) deadLetterRaw(ctx context.Context, rec *kgo.Record, reason, detail string) error {
	metrics.DLQ.WithLabelValues("unknown", reason).Inc()
	out := &kgo.Record{Topic: w.D.Producer.Topic(topics.DLQ), Key: rec.Key, Value: rec.Value, Headers: []kgo.RecordHeader{
		{Key: kafka.HeaderOrigTopic, Value: []byte(rec.Topic)},
		{Key: kafka.HeaderReason, Value: []byte(reason)},
		{Key: kafka.HeaderError, Value: []byte(truncate(detail, 1000))},
	}}
	return w.D.Producer.ProduceSync(ctx, out)
}

// ignoreUnspawned drops the error of a task produced outside job accounting
// (e.g. a DLQ replay of an old job), which must not block the consumer. Any
// other error (Redis unreachable) is returned, so the record is retried:
// otherwise the job would never see the task done and would hang until the
// reaper closed it.
func ignoreUnspawned(err error) error {
	if errors.Is(err, jobs.ErrNeverSpawned) {
		slog.Debug("jobs: done", "err", err)
		return nil
	}
	return err
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// RetryRelay moves parked tasks back to their original topic once due. Each
// record waits for its own due time, so run one consumer per retry topic,
// with room for many records in flight: a record waiting must not hold up
// one due sooner.
type RetryRelay struct {
	Producer *kafka.Producer
}

// retryRelayInflight is how many parked tasks a relay consumer holds waiting
// for their due time; past it, it stops fetching until the earliest are
// relayed.
const retryRelayInflight = 1024

// RetryRelays returns the relay's consumers: one per retry topic, so a task
// parked for an hour never holds up one due in 30 seconds. They share one
// group (and its committed offsets); each member subscribes to one topic.
func RetryRelays(kcfg kafka.ClientConfig, producer *kafka.Producer) ([]*kafka.Consumer, error) {
	relay := &RetryRelay{Producer: producer}
	out := make([]*kafka.Consumer, 0, len(topics.RetryTopics))
	for _, topic := range topics.RetryTopics {
		cons, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: "fbs-retry-relay", Topics: []string{topic},
			MaxInflight: retryRelayInflight, MaxInflightPerPartition: retryRelayInflight, DrainTimeout: 5 * time.Second}, relay.Handle)
		if err != nil {
			for _, c := range out {
				c.Client().Close()
			}
			return nil, err
		}
		out = append(out, cons)
	}
	return out, nil
}

func (r *RetryRelay) Handle(ctx context.Context, rec *kgo.Record) error {
	orig := kafka.HeaderValue(rec, kafka.HeaderOrigTopic)
	if orig == "" {
		return nil
	}
	if nb, err := strconv.ParseInt(kafka.HeaderValue(rec, kafka.HeaderNotBefore), 10, 64); err == nil {
		wait := time.Until(time.UnixMilli(nb))
		if wait > 0 {
			t := time.NewTimer(wait)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
			}
		}
	}
	out := &kgo.Record{Topic: r.Producer.Topic(orig), Key: rec.Key, Value: rec.Value}
	for _, h := range rec.Headers {
		if h.Key == kafka.HeaderType || h.Key == kafka.HeaderContentType || h.Key == kafka.HeaderTraceParent {
			out.Headers = append(out.Headers, h)
		}
	}
	if err := r.Producer.ProduceSync(ctx, out); err != nil {
		return fmt.Errorf("retry relay: %w", err)
	}
	return nil
}
