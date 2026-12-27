package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/htmlx"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
)

// oneExit is a pool with one exit that can load one page an hour, so there is
// one session to share.
func oneExit(t *testing.T, interval time.Duration, change func(*PoolConfig)) *Pool {
	t.Helper()
	proxies, err := proxy.New(config.Proxy{
		Tiers:     []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://203.0.113.10:8000"}}},
		PageLoads: config.PageLoads{Interval: interval, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	cfg := PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1, MaxPerTier: 4,
		PacedWait: 100 * time.Millisecond, SessionWait: 20 * time.Second}
	change(&cfg)
	pool, err := NewPool(cfg, proxies, fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func (p *Pool) inLine(tier string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if l := p.line[tier]; l != nil {
		return len(l.first) + len(l.rest)
	}
	return 0
}

// Tasks that wait for a session get one in the order they asked, on-demand
// ones before the others that go first. One that leaves the line, or comes
// late to it, changes nothing for the rest.
func TestSessionsAreGivenInOrder(t *testing.T) {
	pool := oneExit(t, time.Hour, func(*PoolConfig) {})
	ctx := context.Background()
	id, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	type got struct {
		who string
		id  *Identity
	}
	ch := make(chan got, 20)
	n := 0
	ask := func(ctx context.Context, who string, get func(context.Context, string) (*Identity, error)) {
		t.Helper()
		go func() {
			if id, err := get(ctx, "isp"); err == nil {
				ch <- got{who, id}
			}
		}()
		n++
		for deadline := time.Now().Add(5 * time.Second); pool.inLine("isp") != n; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%d in the line, want %d", pool.inLine("isp"), n)
			}
		}
	}
	serve := func(want string) {
		t.Helper()
		order := ""
		for range len(want) {
			pool.Release(id)
			select {
			case g := <-ch:
				order, id, n = order+g.who, g.id, n-1
			case <-time.After(5 * time.Second):
				t.Fatalf("a free session went to nobody, after %q", order)
			}
		}
		if order != want {
			t.Errorf("served %q, want %q", order, want)
		}
	}
	for _, who := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		ask(ctx, who, pool.Acquire)
	}
	serve("abc")
	gone, leave := context.WithCancel(ctx)
	ask(gone, "x", pool.Acquire)
	ask(ctx, "i", pool.Acquire)
	leave()
	n--
	serve("defghi")

	ask(ctx, "1", pool.AcquireFirst)
	ask(ctx, "2", pool.AcquireFirst)
	ask(ctx, "P", pool.AcquireOnDemand)
	ask(ctx, "Q", pool.AcquireOnDemand)
	ask(ctx, "3", pool.AcquireFirst)
	serve("PQ123")
}

// A task waits for its session up to SessionWait, wherever it is in the
// line, and also while no session is at work: the exits' page loads are
// ready again later. A page load (a mention check) still gives up after
// PacedWait.
func TestSessionWait(t *testing.T) {
	pool := oneExit(t, 400*time.Millisecond, func(*PoolConfig) {})
	ctx := context.Background()
	id, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	pool.Retire(id, "test")
	start := time.Now()
	if _, err := pool.AcquireForPageLoad(ctx, "isp"); !errors.Is(err, proxy.ErrExitsPaced) || time.Since(start) > 200*time.Millisecond {
		t.Fatalf("a page load: %v after %s, want ErrExitsPaced at once", err, time.Since(start))
	}
	if _, err := pool.Acquire(ctx, "isp"); err != nil {
		t.Fatalf("%v, want the session started once the exit could load a page", err)
	}
	if d := time.Since(start); d < 300*time.Millisecond || d > 10*time.Second {
		t.Fatalf("waited %s", d)
	}

	// Whoever is next in the line is woken as the one before leaves it, with
	// a session or without.
	gone, leave := context.WithCancel(ctx)
	got := make(chan error, 2)
	go func() { _, err := pool.Acquire(gone, "isp"); got <- err }()
	for pool.inLine("isp") != 1 {
		time.Sleep(time.Millisecond)
	}
	next := make(chan error, 2)
	for n := 2; n <= 3; n++ {
		go func() { _, err := pool.Acquire(ctx, "isp"); next <- err }()
		for pool.inLine("isp") != n {
			time.Sleep(time.Millisecond)
		}
	}
	leave()
	if err := <-got; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	start = time.Now()
	for range cap(next) {
		if err := <-next; err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d > 15*time.Second {
		t.Errorf("those behind waited %s, though the exit can load a page every 400ms", d)
	}

	pool = oneExit(t, time.Hour, func(c *PoolConfig) { c.SessionWait = 500 * time.Millisecond })
	if _, err := pool.Acquire(ctx, "isp"); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	if _, err := pool.AcquireForPageLoad(ctx, "isp"); !errors.Is(err, proxy.ErrExitsPaced) || time.Since(start) > 400*time.Millisecond {
		t.Errorf("a page load: %v after %s, want ErrExitsPaced after PacedWait (100ms)", err, time.Since(start))
	}
	start = time.Now()
	errs := make(chan error, 3)
	for range cap(errs) {
		go func() { _, err := pool.Acquire(ctx, "isp"); errs <- err }()
	}
	for range cap(errs) {
		if err := <-errs; !errors.Is(err, proxy.ErrExitsPaced) {
			t.Errorf("%v, want ErrExitsPaced", err)
		}
	}
	if d := time.Since(start); d < 500*time.Millisecond || d > 2*time.Second {
		t.Errorf("gave up after %s, want SessionWait (500ms)", d)
	}
}

// A session without tokens starts with a page load: while its exit can't do
// one it is given to nobody. Each task would be sent away with it in turn.
func TestSessionThatCannotStartIsNotGiven(t *testing.T) {
	pool := oneExit(t, time.Hour, func(c *PoolConfig) { c.SessionWait = 300 * time.Millisecond })
	ctx := context.Background()
	id, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	id.TakeReservation() // its page load failed
	pool.Release(id)
	if got, err := pool.Acquire(ctx, "isp"); !errors.Is(err, proxy.ErrExitsPaced) {
		t.Fatalf("got %v, %v: want no session", got, err)
	}
	id.tokens = htmlx.Tokens{LSD: "x"}
	if got, err := pool.Acquire(ctx, "isp"); err != nil || got != id {
		t.Fatalf("got %v, %v: want the session with tokens", got, err)
	}
}
