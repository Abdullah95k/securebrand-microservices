package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/htmlx"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
)

const exitA, exitB = "isp#1", "isp#2"

// restBench is a pool on two exits, with its clock for the exits' rests.
type restBench struct {
	*testing.T
	pool *Pool
	now  time.Time
}

func newRestBench(t *testing.T, cfg ExitRest, most int) *restBench {
	t.Helper()
	proxies, err := proxy.New(config.Proxy{Tiers: []config.ProxyTier{{Name: "isp", Kind: "static_list",
		Endpoints: []string{"http://203.0.113.10:8000", "http://198.51.100.10:8000"}}}})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := LoadFingerprints(fpBytes)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: most, PacedWait: 100 * time.Millisecond, ExitRest: cfg}, proxies, fps,
		func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	b := &restBench{T: t, pool: pool, now: time.Now()}
	pool.refusing.now = func() time.Time { return b.now }
	return b
}

// fill starts every session the pool may hold, with tokens, and gives them back.
func (b *restBench) fill() {
	b.Helper()
	var ids []*Identity
	for range b.pool.cfg.MaxPerTier {
		ids = append(ids, b.get(""))
	}
	for _, id := range ids {
		id.tokens = htmlx.Tokens{LSD: "x", HSI: "1", SpinR: "1", HasteSession: "1"}
		b.pool.Release(id)
	}
}

func (b *restBench) get(kind string) *Identity {
	b.Helper()
	id, err := b.pool.For(kind).Acquire(context.Background(), "isp")
	if err != nil {
		b.Fatalf("%q: %v", kind, err)
	}
	return id
}

// on takes sessions for kind until one is on exit, and gives the others back.
func (b *restBench) on(exit, kind string) *Identity {
	b.Helper()
	var others []*Identity
	defer func() {
		for _, id := range others {
			b.pool.Release(id)
		}
	}()
	for range b.pool.cfg.MaxPerTier {
		id := b.get(kind)
		if id.Endpoint.Exit == exit {
			return id
		}
		others = append(others, id)
	}
	b.Fatalf("no session on %s for %q", exit, kind)
	return nil
}

// answer ends id's task with an answer. Its own rest after a refusal doesn't
// matter here.
func (b *restBench) answer(id *Identity, c detect.Class) {
	Outcome(id, c)
	id.cooldown = time.Time{}
	b.pool.Release(id)
}

// exits are where n tasks of a kind, at work at once, get their sessions.
func (b *restBench) exits(kind string, n int) map[string]int {
	b.Helper()
	got, ids := map[string]int{}, []*Identity{}
	for range n {
		id := b.get(kind)
		got[id.Endpoint.Exit]++
		ids = append(ids, id)
	}
	for _, id := range ids {
		b.pool.Release(id)
	}
	return got
}

// An exit that refuses a kind of task, whoever asks, gets none of it for a
// while, and the others as before; then one try at a time.
func TestExitRestsFromWhatItRefuses(t *testing.T) {
	b := newRestBench(t, ExitRest{After: 3, Pause: 5 * time.Minute, MaxPause: 15 * time.Minute}, 8)
	b.fill()
	late := b.on(exitA, "timeline")
	for range 2 {
		b.answer(b.on(exitA, "timeline"), detect.RateLimited)
	}
	b.answer(b.on(exitA, "timeline"), detect.OK) // the run ends
	for range 2 {
		b.answer(b.on(exitA, "timeline"), detect.RateLimited)
	}
	if got := b.exits("timeline", 7); got[exitA] == 0 {
		t.Fatalf("two refusals in a row closed it: %v", got)
	}
	b.answer(b.on(exitA, "timeline"), detect.RateLimited)
	if got := b.exits("timeline", 4); got[exitB] != 4 {
		t.Fatalf("timelines while %s refuses them: %v", exitA, got)
	}
	if got := b.exits("replies", 7); got[exitA] != 3 {
		t.Fatalf("replies meanwhile: %v", got)
	}

	// One that was under way is refused as well: no reason for a longer rest.
	b.now = b.now.Add(4 * time.Minute)
	b.answer(late, detect.RateLimited)
	b.now = b.now.Add(61 * time.Second)
	if got := b.exits("timeline", 5); got[exitA] != 1 {
		t.Fatalf("its rest is over, one may try: %v", got)
	}

	// Each refused try doubles the rest, up to the longest.
	for i, pause := range []time.Duration{10 * time.Minute, 15 * time.Minute, 15 * time.Minute} {
		b.answer(b.on(exitA, "timeline"), detect.RateLimited)
		b.now = b.now.Add(pause - time.Second)
		if got := b.exits("timeline", 4); got[exitA] != 0 {
			t.Fatalf("try %d: back too soon: %v", i, got)
		}
		b.now = b.now.Add(2 * time.Second)
	}
	b.answer(b.on(exitA, "timeline"), detect.OK)
	if got := b.exits("timeline", 8); got[exitA] != 4 {
		t.Fatalf("after an answer all may use it again: %v", got)
	}
}

// A try that got no answer doesn't keep the exit closed.
func TestExitTryWithoutAnAnswer(t *testing.T) {
	b := newRestBench(t, ExitRest{After: 1, Pause: 5 * time.Minute, MaxPause: 15 * time.Minute}, 4)
	b.fill()
	b.answer(b.on(exitA, "comments"), detect.RateLimited)
	b.now = b.now.Add(6 * time.Minute)
	try := b.on(exitA, "comments")
	if !try.AfterRest() {
		t.Fatal("the brake counts the try")
	}
	if got := b.exits("comments", 2); got[exitA] != 0 {
		t.Fatalf("a second one at the same time: %v", got)
	}
	b.answer(try, detect.Transport)
	if again := b.on(exitA, "comments"); !again.tries {
		t.Fatal("the next one is the try")
	} else if Outcome(again, detect.OK); again.AfterRest() {
		t.Fatal("only its first answer is")
	}
}

// A task whose kind every exit refuses doesn't hold up those behind it, or on
// the other side of the line, that the exits answer, and is served once one
// answers it again.
func TestRefusedKindHoldsUpNobody(t *testing.T) {
	for _, first := range []bool{false, true} {
		b := newRestBench(t, ExitRest{After: 1, Pause: 5 * time.Minute, MaxPause: 15 * time.Minute}, 2)
		b.fill()
		for _, exit := range []string{exitA, exitB} {
			b.answer(b.on(exit, "timeline"), detect.RateLimited)
		}
		ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		got := make(chan *Identity)
		go func() {
			id, _ := b.pool.For("timeline").Acquire(ctx, "isp")
			got <- id
		}()
		for waits := 0; waits == 0; time.Sleep(time.Millisecond) {
			b.pool.mu.Lock()
			if waits = len(b.pool.line["isp"].rest); waits > 0 {
				b.pool.line["isp"].given = restShare - 1 // its turn
			}
			b.pool.mu.Unlock()
		}
		comments := b.pool.For("comments")
		acquire := comments.Acquire
		if first {
			acquire = comments.AcquireFirst
		}
		soon, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		id, err := acquire(soon, "isp")
		if err != nil {
			t.Fatalf("first %v: comments wait for a timeline that no exit gives: %v", first, err)
		}
		b.pool.Release(id)
		b.pool.refusing.mu.Lock()
		delete(b.pool.refusing.m, exitKind{exitB, "timeline"})
		b.pool.refusing.mu.Unlock()
		if id := <-got; id == nil || id.Endpoint.Exit != exitB {
			t.Fatalf("first %v: the timeline got %v", first, id)
		}
	}
}

// Without leave for a new session a task waits for one of those at work.
func TestNewSessionsNeedLeave(t *testing.T) {
	b := newRestBench(t, ExitRest{}, 4)
	may := true
	b.pool.cfg.MayStart = func() bool { return may }
	id := b.get("")
	may = false
	if other, err := b.pool.Acquire(context.Background(), "isp"); !errors.Is(err, proxy.ErrExitsPaced) {
		t.Fatalf("a new session without leave: %v, %v", other, err)
	}
	b.pool.Release(id)
	if again := b.get(""); again != id {
		t.Fatal("the one at work wasn't used again")
	}
}

// No session, and so no page load, is started on an exit for what it refuses.
func TestNoNewSessionWhereItIsRefused(t *testing.T) {
	b := newRestBench(t, ExitRest{After: 1, Pause: 5 * time.Minute, MaxPause: 15 * time.Minute}, 6)
	id := b.on(exitA, "timeline")
	Outcome(id, detect.RateLimited)
	var ids []*Identity
	for range 3 {
		next := b.get("timeline")
		if next.Endpoint.Exit != exitB {
			t.Fatalf("a new session on %s", next.Endpoint.Exit)
		}
		ids = append(ids, next)
	}
	for _, id := range append(ids, id) {
		b.pool.Release(id)
	}
	// With both closed a task waits, and gives up as for any other session.
	Outcome(b.on(exitB, "timeline"), detect.RateLimited)
	if id, err := b.pool.For("timeline").Acquire(context.Background(), "isp"); err == nil {
		t.Fatalf("a session on %s though both refuse", id.Endpoint.Exit)
	}
	if got := b.exits("", 2); got[exitA]+got[exitB] != 2 {
		t.Fatalf("a task without a kind: %v", got)
	}
}

// Off, nothing is kept.
func TestExitRestOff(t *testing.T) {
	b := newRestBench(t, ExitRest{}, 4)
	b.fill()
	for range 5 {
		b.answer(b.on(exitA, "timeline"), detect.RateLimited)
	}
	if got := b.exits("timeline", 4); got[exitA] != 2 || len(b.pool.refusing.m) != 0 {
		t.Fatalf("off: %v, %d kept", got, len(b.pool.refusing.m))
	}
}
