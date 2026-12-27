package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// A post whose comments task waits for its turn isn't queued again: whoever
// asks for it leaves the count with that task. Only a task its job still
// counts on, and that brings as much and as soon, stands for another.
func TestJoinWaiting(t *testing.T) {
	r := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	tr := New(r)
	ctx := context.Background()
	at := time.UnixMilli(1_700_000_000_000)
	ask := func(post int64, w Waiting) string {
		t.Helper()
		job, err := tr.JoinWaiting(ctx, post, w)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	waits := func(post int64, w Waiting) {
		t.Helper()
		if job := ask(post, w); job != "" {
			t.Fatalf("task %s joined job %s, want it queued", w.Task, job)
		}
		must(tr.Spawn(ctx, w.Job, w.Task))
	}
	noted := func(post int64, want Waiting) {
		t.Helper()
		if got, ok, err := tr.WaitingFor(ctx, post); err != nil || !ok || got != want {
			t.Fatalf("noted %+v (%v, %v), want %+v", got, ok, err, want)
		}
	}
	first := Waiting{Job: "j1", Task: "t1", Count: 10, At: at}
	later := func(job, task string, count int64) Waiting {
		return Waiting{Job: job, Task: task, Count: count, At: at.Add(time.Hour)}
	}
	waits(1, first)
	noted(1, first)
	if job := ask(1, later("j2", "t2", 14)); job != "j1" {
		t.Fatalf("joined %q, want j1's task", job)
	}
	noted(1, Waiting{Job: "j1", Task: "t1", Count: 14, At: at.Add(time.Hour)})
	if job := ask(1, later("j3", "t3", 12)); job != "j1" {
		t.Fatalf("joined %q, want j1's task", job)
	}
	noted(1, Waiting{Job: "j1", Task: "t1", Count: 14, At: at.Add(time.Hour)}) // the highest
	// The run that queued it, run again before it was sent, sends it.
	if job := ask(1, first); job != "" {
		t.Fatalf("a task waits for itself: %q", job)
	}

	// Its read begins: only its own note, once, with what was left.
	if _, ok, err := tr.TakeWaiting(ctx, 1, "t9"); ok || err != nil {
		t.Fatalf("another task took the note: %v", err)
	}
	must(tr.Spawn(ctx, "j4", "t4"))
	if job := ask(1, later("j4", "t4", 20)); job != "j1" {
		t.Fatalf("joined %q", job)
	}
	if w, ok, err := tr.TakeWaiting(ctx, 1, "t1"); !ok || err != nil || w.Count != 20 || w.Job != "j1" {
		t.Fatalf("took %+v, %v, %v", w, ok, err)
	}
	if _, ok, _ := tr.TakeWaiting(ctx, 1, "t1"); ok {
		t.Fatal("taken twice")
	}
	// What is asked for from then on waits for itself, and the first task
	// put back in its line leaves that alone.
	waits(1, later("j5", "t5", 21))
	must(tr.WaitAgain(ctx, 1, first))
	noted(1, later("j5", "t5", 21))
	// Put back, it keeps what was left with it; only its line may change.
	moved := later("j5", "t5", 3)
	moved.First = true
	must(tr.WaitAgain(ctx, 1, moved))
	noted(1, Waiting{Job: "j5", Task: "t5", First: true, Count: 21, At: at.Add(time.Hour)})
	must(tr.WaitAgain(ctx, 2, first))
	noted(2, first)

	// What doesn't stand for the task asked for.
	with := func(w Waiting, full, first bool) Waiting { w.Full, w.First = full, first; return w }
	for i, c := range []struct {
		name         string
		waits, asked Waiting
		end          func()
		joins        bool
	}{
		{name: "a whole read for new comments", waits: with(first, true, false), asked: later("k", "k", 11), joins: true},
		{name: "new comments for a whole read", waits: first, asked: with(later("k", "k", 11), true, false)},
		{name: "the first line for the lane's", waits: with(first, false, true), asked: later("k", "k", 11), joins: true},
		{name: "the lane's line for the first", waits: first, asked: with(later("k", "k", 11), false, true)},
		{name: "a task that ended", waits: first, asked: later("k", "k", 11), end: func() { _, err := tr.Done(ctx, "j1", "t1", nil); must(err) }},
		{name: "a cancelled job's", waits: Waiting{Job: "j7", Task: "t7", Count: 1, At: at}, asked: later("k", "k", 11), end: func() { must(tr.Cancel(ctx, "j7")) }},
	} {
		post := int64(100 + i)
		waits(post, c.waits)
		if c.end != nil {
			c.end()
		}
		if job := ask(post, c.asked); (job != "") != c.joins {
			t.Errorf("%s: joined %q, want joined %v", c.name, job, c.joins)
		}
		want := c.asked
		if c.joins {
			want = c.waits
			want.Count, want.At = c.asked.Count, c.asked.At
		}
		noted(post, want)
	}
	// Queued but never sent (its run died before): no job counts on it.
	if job := ask(200, Waiting{Job: "j8", Task: "t8", Count: 1, At: at}); job != "" {
		t.Fatal(job)
	}
	if job := ask(200, later("k", "k2", 11)); job != "" {
		t.Errorf("joined %q, a task never sent", job)
	}
}
