package session

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/htmlx"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

func TestBreakerRetiresIdleIdentitiesAndFeedsOutcomes(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers: []config.ProxyTier{{Name: "isp", Kind: "static_list",
			Endpoints: []string{"http://203.0.113.10:8000", "http://198.51.100.10:8000"}}},
		Breaker: breaker.Config{MinEvents: 2, OpenRate: 0.5, Cooldown: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := LoadFingerprints(fpBytes)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: 4}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, err := pool.Acquire(ctx, "isp")
	if err != nil || a.Endpoint.Bucket != "isp/net#1" {
		t.Fatalf("%+v %v", a.Endpoint, err)
	}
	pool.Release(a)

	// Outcomes recorded on an identity reach its bucket's breaker.
	b, _ := pool.Acquire(ctx, "isp")
	if b != a {
		t.Fatal("the idle identity is reused while its bucket is closed")
	}
	Outcome(b, detect.Transport)
	Outcome(b, detect.Transport)
	if !proxies.IsOpen(a.Endpoint) {
		t.Fatal("two transport failures of two must open the bucket")
	}
	pool.Release(b)

	c, err := pool.Acquire(ctx, "isp")
	if err != nil || c == a || c.Endpoint.Bucket != "isp/net#2" {
		t.Fatalf("want a fresh identity on the other /24: %+v %v", c.Endpoint, err)
	}
	if pool.live["isp"] != 1 || len(pool.all) != 1 {
		t.Fatalf("the identity on the open bucket must be retired: live=%d tracked=%d", pool.live["isp"], len(pool.all))
	}
}

// An exit that stopped answering retires its identity; failures broken up
// by answers do not.
func TestTransportFailuresRetireAnIdentity(t *testing.T) {
	id := newIdentity("x", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, nil, nil, 1, 1, 0)
	for range 20 {
		for range MaxTransportFailures - 1 {
			if retire, _ := id.Record(detect.Transport); retire {
				t.Fatal("retired on failures broken up by answers")
			}
		}
		id.Record(detect.OK)
	}
	for i := 1; i <= MaxTransportFailures; i++ {
		retire, reason := id.Record(detect.Transport)
		if retire != (i == MaxTransportFailures) || (retire && reason != "transport") {
			t.Fatalf("failure %d: retire=%v reason=%q", i, retire, reason)
		}
	}
	if id.RetireReason() != "transport" {
		t.Fatalf("reason %q", id.RetireReason())
	}
}

// Rate limits fall on the exit: an identity waits them out, longer each
// time, and is retired as blocked only after MaxRateLimits in a row.
func TestRateLimitsCoolAnIdentityDown(t *testing.T) {
	id := newIdentity("x", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, nil, nil, 1, 1, 0)
	var last time.Duration
	for i := 1; i < MaxRateLimits; i++ {
		if retire, _ := id.Record(detect.RateLimited); retire {
			t.Fatalf("retired after %d rate limits", i)
		}
		if !id.coolingDown() {
			t.Fatalf("not cooling down after rate limit %d", i)
		}
		id.mu.Lock()
		wait := time.Until(id.cooldown)
		id.mu.Unlock()
		if wait < last {
			t.Fatalf("cooldown %s after %s", wait, last)
		}
		last = wait
	}
	if last < 59*time.Minute || last > time.Hour {
		t.Errorf("the last rest is %s, want an hour", last)
	}
	// An answer in between starts the count again, however many limits came
	// before it: the identity works.
	if retire, reason := id.Record(detect.OK); retire {
		t.Fatalf("retired as %s by an answer", reason)
	}
	for i := 1; i < MaxRateLimits; i++ {
		if retire, _ := id.Record(detect.RateLimited); retire {
			t.Fatalf("retired after an answer and %d rate limits", i)
		}
	}
	if retire, reason := id.Record(detect.RateLimited); !retire || reason != "blocked" {
		t.Fatalf("after %d in a row: retire=%v reason=%q", MaxRateLimits, retire, reason)
	}
	// A login wall still retires at once.
	w := newIdentity("y", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, nil, nil, 1, 1, 0)
	if retire, reason := w.Record(detect.LoginWall); !retire || reason != "login_wall" {
		t.Fatalf("login wall: %v %q", retire, reason)
	}
}

// doer fails every request with the error fail returns.
type doer struct {
	transport.Doer
	fail func() error
}

func (d doer) Do(context.Context, *transport.Request) (*transport.Response, error) {
	return nil, d.fail()
}

// A load that got no response is marked ErrTransport and counts against the
// exit; one cancelled by its caller does not.
func TestCancelledLoadsDoNotRetireAnIdentity(t *testing.T) {
	base, _ := url.Parse("https://www.facebook.com")
	l := &Loader{Rules: detect.DefaultRules()}
	cancelled := newIdentity("c", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, nil, base, 1000, 10, 0)
	dead := newIdentity("d", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, nil, base, 1000, 10, 0)
	std := transport.NewStd(time.Second)
	for range MaxTransportFailures {
		ctx, cancel := context.WithCancel(context.Background())
		cancelled.Doer = doer{Doer: std, fail: func() error { cancel(); return ctx.Err() }}
		if _, err := l.Load(ctx, cancelled, "https://www.facebook.com/x"); !errors.Is(err, ErrTransport) {
			t.Fatalf("cancelled load: %v", err)
		}
		dead.Doer = doer{Doer: std, fail: func() error { return errors.New("awaiting headers") }}
		if _, err := l.Load(context.Background(), dead, "https://www.facebook.com/x"); !errors.Is(err, ErrTransport) {
			t.Fatalf("dead load: %v", err)
		}
	}
	if r := cancelled.RetireReason(); r != "" {
		t.Fatalf("cancelled loads retired the identity: %q", r)
	}
	if r := dead.RetireReason(); r != "transport" {
		t.Fatalf("dead exit: %q", r)
	}
}

// serves answers every request with a 200 and body.
type serves struct {
	transport.Doer
	body string
}

func (s serves) Do(context.Context, *transport.Request) (*transport.Response, error) {
	return &transport.Response{Status: 200, Header: http.Header{"Content-Type": {"text/html"}}, Body: []byte(s.body)}, nil
}

// A page that names nothing (restricted to logged-in viewers, or removed,
// whatever else it holds) is unavailable, marked as such, and its session
// tokens are kept; a public page is left as it was.
func TestLoadPagesThatNameNothing(t *testing.T) {
	const tokens = `<script>{"define":[["LSD",[],{"token":"AVq"},323],["SiteData",[],{"hsi":"7431000000000000001"},317]]}</script>`
	base, _ := url.Parse("https://www.facebook.com")
	l := &Loader{Rules: detect.DefaultRules()}
	for name, c := range map[string]struct {
		body         string
		want         detect.Class
		bootstrapped bool
	}{
		"restricted":  {`<html><title>Facebook</title>` + tokens + `</html>`, detect.ContentUnavailable, true},
		"escaped ids": {tokens + `<script>require("x","{\"id\":\"100064000000777\"}")</script>`, detect.OK, true},
		"public page": {tokens + `<script>{"user":{"id":"100064000000777"}}</script>`, detect.OK, true},
		"login form":  {`<form id="login_form"></form>` + tokens, detect.ContentUnavailable, true},
	} {
		id := newIdentity(name, proxy.Endpoint{Tier: "isp"}, Fingerprint{}, serves{Doer: transport.NewStd(time.Second), body: c.body}, base, 1000, 10, 0)
		pl, err := l.Load(context.Background(), id, "https://www.facebook.com/x")
		if err != nil || pl.Class != c.want || pl.NamesNothing != (c.want == detect.ContentUnavailable) || id.Bootstrapped() != c.bootstrapped {
			t.Errorf("%s: class %v (%v), bootstrapped %v, err %v", name, pl.Class, pl.Reason, id.Bootstrapped(), err)
		}
	}
}

func TestLoadRefusesOtherSites(t *testing.T) {
	base, _ := url.Parse("https://www.facebook.com")
	l := &Loader{Rules: detect.DefaultRules()}
	for _, raw := range []string{
		"https://attacker.example/x",
		"https://facebook.com.attacker.example/x",
		"https://notfacebook.com/x",
		"ftp://www.facebook.com/x",
		"/relative",
		"://bad",
	} {
		id := newIdentity("a", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, failDoer{transport.NewStd(time.Second)}, base, 1000, 10, 0)
		if _, err := l.Load(context.Background(), id, raw); err == nil || id.RetireReason() != "" {
			t.Errorf("%s: loaded (err %v, retired %q)", raw, err, id.RetireReason())
		}
	}
	const tokens = `<script>{"define":[["LSD",[],{"token":"AVq"},323]]}</script>`
	for _, raw := range []string{"https://www.facebook.com/nike", "https://m.facebook.com/nike"} {
		id := newIdentity("b", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, serves{Doer: transport.NewStd(time.Second), body: tokens}, base, 1000, 10, 0)
		if _, err := l.Load(context.Background(), id, raw); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// failDoer fails the test if a request is sent.
type failDoer struct{ transport.Doer }

func (failDoer) Do(context.Context, *transport.Request) (*transport.Response, error) {
	panic("a request was sent")
}

// Walls on page loads pause the exit's page loads but leave its breaker
// alone, so identities that already have tokens keep serving GraphQL there;
// GraphQL blocks still open it.
func TestPageLoadWallsLeaveTheExitServing(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers:     []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://isp.proxy.example:10001"}}},
		Breaker:   breaker.Config{MinEvents: 2, OpenRate: 0.5, Cooldown: time.Hour},
		PageLoads: config.PageLoads{Interval: time.Minute, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := LoadFingerprints(fpBytes)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: 4}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	id, err := pool.Acquire(context.Background(), "isp")
	if err != nil {
		t.Fatal(err)
	}
	if !id.TakeReservation() || id.TakeReservation() {
		t.Fatal("a new identity holds one reserved page load")
	}
	for range 5 {
		PageOutcome(id, detect.LoginWall)
	}
	if proxies.IsOpen(id.Endpoint) {
		t.Fatal("page-load walls opened the exit")
	}
	if proxies.TakePageLoad(id.Endpoint) {
		t.Fatal("a walled exit must back off its page loads")
	}
	Outcome(id, detect.RateLimited)
	Outcome(id, detect.RateLimited)
	if !proxies.IsOpen(id.Endpoint) {
		t.Fatal("GraphQL blocks must open the exit")
	}
}

type gateFunc func(proxy.Endpoint) (bool, string)

func (f gateFunc) PageLoad(ep proxy.Endpoint) (bool, string) { return f(ep) }

// Loader.Load takes a slot from the exit's gate before any page load.
// Refused, nothing is sent: ErrPaced (ErrExitPaused while the exit backs
// off). An identity without tokens is then retired, so the next task gets
// a fresh one on an exit that can load; one with tokens is kept for
// GraphQL. A new identity's reservation spares it the gate once, while
// young.
func TestLoaderPageGate(t *testing.T) {
	refuse := func(why string) *Loader {
		return &Loader{Gate: gateFunc(func(proxy.Endpoint) (bool, string) { return false, why })}
	}
	id := newIdentity("a", proxy.Endpoint{Tier: "isp", Exit: "isp#1"}, Fingerprint{}, nil, nil, 1, 1, 100)
	if _, err := refuse("paced").Load(context.Background(), id, "https://www.facebook.com/x"); !errors.Is(err, ErrPaced) || errors.Is(err, ErrExitPaused) {
		t.Fatalf("paced: %v", err)
	}
	if id.RetireReason() != "paced" {
		t.Fatalf("an identity without tokens is retired: %q", id.RetireReason())
	}
	ok := newIdentity("b", proxy.Endpoint{Tier: "isp", Exit: "isp#1"}, Fingerprint{}, nil, nil, 1, 1, 100)
	ok.SetTokens(htmlx.Tokens{LSD: "x"})
	if _, err := refuse("backoff").Load(context.Background(), ok, "https://www.facebook.com/x"); !errors.Is(err, ErrExitPaused) || !errors.Is(err, ErrPaced) {
		t.Fatalf("backoff: %v", err)
	}
	if ok.RetireReason() != "" {
		t.Fatalf("an identity with tokens is kept: %q", ok.RetireReason())
	}

	young := newIdentity("c", proxy.Endpoint{}, Fingerprint{}, nil, nil, 1, 1, 100)
	young.reserved = true
	if !young.TakeReservation() || young.TakeReservation() {
		t.Fatal("a young identity's reservation is good once")
	}
	old := newIdentity("d", proxy.Endpoint{}, Fingerprint{}, nil, nil, 1, 1, 100)
	old.reserved, old.born = true, time.Now().Add(-time.Minute)
	if old.TakeReservation() {
		t.Fatal("a reservation older than its TTL is gone")
	}
}

// Soft errors in a row drop the identity's tokens at the second (so its
// next use reloads them) and retire it at MaxSoftErrors, fresh tokens or not:
// the page load that brings them doesn't end the run, a request that works
// does, and transport failures leave it as it is.
func TestSoftErrorsRefreshThenRetireAnIdentity(t *testing.T) {
	id := newIdentity("s", proxy.Endpoint{Tier: "isp"}, Fingerprint{}, nil, nil, 1, 1, 0)
	tokens := htmlx.Tokens{LSD: "lsd"}
	id.SetTokens(tokens)
	if retire, _ := id.Record(detect.SoftError); retire || !id.Bootstrapped() {
		t.Fatal("one soft error keeps the tokens")
	}
	id.Record(detect.OK)
	id.Record(detect.SoftError)
	id.Record(detect.Transport)
	if !id.Bootstrapped() {
		t.Fatal("soft errors broken up by a success are not in a row")
	}
	id.Record(detect.SoftError) // second in a row: the transport failure counts for neither
	if id.Bootstrapped() {
		t.Fatal("two soft errors in a row drop the tokens")
	}
	PageOutcome(id, detect.OK) // the page load for fresh tokens
	id.SetTokens(tokens)
	if retire, _ := id.Record(detect.SoftError); retire || !id.Bootstrapped() {
		t.Fatal("the third soft error drops the fresh tokens again, or retires the identity")
	}
	if retire, reason := id.Record(detect.SoftError); !retire || reason != "soft_errors" {
		t.Fatalf("after %d soft errors in a row: retire=%v reason=%q", MaxSoftErrors, retire, reason)
	}
}

// When no exit can start a new identity (they pace their page loads) while
// identities of the tier are at work, Acquire waits for one to be released
// instead of failing at once, which sends the task round the retry topics:
// up to PacedWait. With none at work there is nothing to wait for.
func TestAcquireWaitsForAReleaseWhileExitsArePaced(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers:     []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://203.0.113.10:8000"}}},
		PageLoads: config.PageLoads{Interval: time.Hour, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 4, PacedWait: 300 * time.Millisecond}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, err := pool.Acquire(ctx, "isp") // takes the exit's page load
	if err != nil {
		t.Fatal(err)
	}
	go func() { time.Sleep(50 * time.Millisecond); pool.Release(a) }()
	start := time.Now()
	b, err := pool.Acquire(ctx, "isp")
	if err != nil || b != a {
		t.Fatalf("got %v, %v: want the identity released while waiting", b, err)
	}
	if time.Since(start) > 250*time.Millisecond {
		t.Fatalf("waited %s for a release 50ms away", time.Since(start))
	}

	// The same when the exit backs off after a walled page load.
	proxies.ObservePageLoad(b.Endpoint, detect.LoginWall)
	go func() { time.Sleep(50 * time.Millisecond); pool.Release(b) }()
	start = time.Now()
	if c, err := pool.Acquire(ctx, "isp"); err != nil || c != b || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("got %v, %v after %s: want the identity released while waiting", c, err, time.Since(start))
	}

	// b is held and never released: the wait gives up after PacedWait.
	start = time.Now()
	if _, err := pool.Acquire(ctx, "isp"); !errors.Is(err, proxy.ErrTierOpen) {
		t.Fatalf("%v, want ErrTierOpen", err)
	}
	if d := time.Since(start); d < 300*time.Millisecond || d > 900*time.Millisecond {
		t.Fatalf("gave up after %s, want PacedWait (300ms)", d)
	}
	if pool.live["isp"] != 1 {
		t.Fatalf("live %d", pool.live["isp"])
	}

	// With no identity at work, there is nothing to wait for.
	pool.Retire(b, "test")
	start = time.Now()
	if _, err := pool.Acquire(ctx, "isp"); !errors.Is(err, proxy.ErrTierOpen) || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("%v after %s, want ErrTierOpen at once", err, time.Since(start))
	}
}

// With every breaker of the tier open, an identity released there would be
// retired: Acquire does not wait for one.
func TestAcquireDoesNotWaitWhenEveryBreakerIsOpen(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers:   []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://203.0.113.10:8000"}}},
		Breaker: breaker.Config{MinEvents: 1, OpenRate: 0.5, Cooldown: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 4, PacedWait: time.Minute}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	a, err := pool.Acquire(context.Background(), "isp")
	if err != nil {
		t.Fatal(err)
	}
	proxies.Observe(a.Endpoint, detect.LoginWall)
	start := time.Now()
	if _, err := pool.Acquire(context.Background(), "isp"); !errors.Is(err, proxy.ErrTierOpen) || time.Since(start) > time.Second {
		t.Fatalf("%v after %s, want ErrTierOpen at once", err, time.Since(start))
	}
}

// An idle identity retired because its bucket's breaker opened leaves
// fbs_identity_active, even when no identity replaces it.
func TestBreakerRetireUpdatesActiveGauge(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers:   []config.ProxyTier{{Name: "gauge", Kind: "static_list", Endpoints: []string{"http://203.0.113.10:8000"}}},
		Breaker: breaker.Config{MinEvents: 1, OpenRate: 0.5, Cooldown: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 4}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	gauge := metrics.IdentityActive.WithLabelValues("gauge")
	a, err := pool.Acquire(context.Background(), "gauge")
	if err != nil {
		t.Fatal(err)
	}
	pool.Release(a)
	if v := gaugeValue(t, gauge); v != 1 {
		t.Fatalf("active = %v with one identity", v)
	}
	proxies.Observe(a.Endpoint, detect.LoginWall)
	if _, err := pool.Acquire(context.Background(), "gauge"); !errors.Is(err, proxy.ErrTierOpen) {
		t.Fatalf("%v, want ErrTierOpen", err)
	}
	if v := gaugeValue(t, gauge); v != 0 || pool.live["gauge"] != 0 {
		t.Fatalf("active = %v, live = %d after the breaker retired the only identity", v, pool.live["gauge"])
	}
}

func gaugeValue(t *testing.T, g interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

// A task whose first request is a page load gets an identity whose exit can
// load a page now: not the idle identity on an exit that just loaded one
// (which plain Acquire hands out first), but one on another exit; and when
// no exit can, it waits, then says the exits are paced.
func TestAcquireForPageLoadPicksAnExitThatCanLoad(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers: []config.ProxyTier{{Name: "isp", Kind: "static_list",
			Endpoints: []string{"http://203.0.113.10:8000", "http://198.51.100.10:8000"}}},
		PageLoads: config.PageLoads{Interval: time.Hour, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 4, PacedWait: 200 * time.Millisecond}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, err := pool.AcquireForPageLoad(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	pool.Release(a)
	// Still holding the page load reserved at its creation: usable.
	if again, err := pool.AcquireForPageLoad(ctx, "isp"); err != nil || again != a {
		t.Fatalf("got %v, %v: want the identity holding its reservation", again, err)
	}
	if !a.TakeReservation() {
		t.Fatal("no reservation")
	}
	pool.Release(a)
	// Its exit loaded a page: plain Acquire would hand a out again; a page
	// load gets a new identity on the other exit.
	b, err := pool.AcquireForPageLoad(ctx, "isp")
	if err != nil || b == a || b.Endpoint.Exit == a.Endpoint.Exit {
		t.Fatalf("got %+v, %v: want a new identity on the other exit", b, err)
	}
	if !b.TakeReservation() {
		t.Fatal("the new identity holds no page load")
	}
	b.tokens = htmlx.Tokens{LSD: "x"} // that page load brought them
	pool.Release(b)
	if c, _ := pool.Acquire(ctx, "isp"); c != b {
		t.Fatal("plain Acquire no longer hands out the identity released last")
	} else {
		pool.Release(c)
	}
	// Both exits just loaded a page: it waits PacedWait, then gives up.
	start := time.Now()
	if _, err := pool.AcquireForPageLoad(ctx, "isp"); !errors.Is(err, proxy.ErrExitsPaced) {
		t.Fatalf("%v, want ErrExitsPaced", err)
	}
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Fatalf("gave up after %s, want PacedWait", d)
	}
	if pool.live["isp"] != 2 {
		t.Fatalf("live %d", pool.live["isp"])
	}
}

// At the identity cap, with no idle identity whose exit can load a page, a
// page load gives up after PacedWait instead of waiting for good.
func TestAcquireForPageLoadAtTheCapGivesUp(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers:     []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://203.0.113.10:8000"}}},
		PageLoads: config.PageLoads{Interval: time.Hour, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 1, PacedWait: 200 * time.Millisecond}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	a, err := pool.Acquire(context.Background(), "isp")
	if err != nil || !a.TakeReservation() {
		t.Fatal(err)
	}
	pool.Release(a)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := pool.AcquireForPageLoad(ctx, "isp"); !errors.Is(err, proxy.ErrExitsPaced) {
		t.Fatalf("%v, want ErrExitsPaced", err)
	}
	if d := time.Since(start); d < 200*time.Millisecond || d > 2*time.Second {
		t.Fatalf("gave up after %s, want PacedWait", d)
	}
}

// While tasks of new posts and others wait for sessions, those of new posts
// get three of every four that come free, and the others the fourth: they
// never stand still. Alone, either gets every one.
func TestAcquireFirstGoesBeforeTheOthers(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{
		Tiers:     []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://203.0.113.10:8000"}}},
		PageLoads: config.PageLoads{Interval: time.Hour, Backoff: time.Hour, MaxBackoff: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, _ := LoadFingerprints(fpBytes)
	pool, err := NewPool(PoolConfig{BaseURL: "https://www.facebook.com", Profile: "chrome_146", IdentityRPS: 1, IdentityBurst: 1,
		MaxPerTier: 4, PacedWait: 20 * time.Second}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	id, err := pool.Acquire(ctx, "isp") // the only session there can be
	if err != nil {
		t.Fatal(err)
	}
	type got struct {
		first bool
		id    *Identity
	}
	ch := make(chan got)
	ask := func(first bool, n int) {
		for range n {
			go func() {
				get := pool.Acquire
				if first {
					get = pool.AcquireFirst
				}
				id, err := get(ctx, "isp")
				if err != nil {
					t.Errorf("first %v: %v", first, err)
				}
				ch <- got{first, id}
			}()
		}
	}
	waiting := func(first, rest int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			pool.mu.Lock()
			l := *pool.line["isp"]
			pool.mu.Unlock()
			if len(l.first) == first && len(l.rest) == rest {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("waiting: %+v, want %d and %d", l, first, rest)
			}
		}
	}
	ask(false, 10)
	waiting(0, 10)
	ask(true, 6)
	waiting(6, 10)
	order := ""
	for range 16 {
		pool.Release(id)
		select {
		case g := <-ch:
			id = g.id
			if g.first {
				order += "n"
			} else {
				order += "-"
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("a free session went to nobody, after %q", order)
		}
	}
	// After the 6th new-post task the others are alone.
	if want := "nnn-nnn---------"; order != want {
		t.Errorf("order %q, want %q", order, want)
	}

	// A mention check waiting for an address that can load a page takes no
	// part: it would hold up sessions it can't use.
	id.TakeReservation()
	id.tokens = htmlx.Tokens{LSD: "x"}
	go func() { _, _ = pool.AcquireForPageLoad(ctx, "isp") }()
	time.Sleep(20 * time.Millisecond)
	ask(true, 4)
	waiting(4, 0)
	for range 4 {
		pool.Release(id)
		select {
		case g := <-ch:
			id = g.id
		case <-time.After(5 * time.Second):
			t.Fatal("a mention check held up a free session")
		}
	}
}

// The figures that tell a limit on the session from one on its exit: the
// answers after a rest, by how many limits came before it, and the requests
// an identity had made when it was retired.
func TestRestsAndRequestsAreCounted(t *testing.T) {
	pool, _ := storePool(t, nil, storeExits...)
	id, err := pool.Acquire(context.Background(), "isp")
	if err != nil {
		t.Fatal(err)
	}
	after := func(limits, class string) float64 {
		return testutil.ToFloat64(metrics.IdentityAfterRest.WithLabelValues(limits, class))
	}
	ok2, limited1, ok0 := after("2", "ok"), after("1", "rate_limited"), after("0", "ok")
	PageOutcome(id, detect.OK)
	for _, c := range []detect.Class{detect.OK, detect.RateLimited, detect.RateLimited, detect.OK, detect.OK} {
		Outcome(id, c)
	}
	if after("2", "ok") != ok2+1 || after("1", "rate_limited") != limited1+1 || after("0", "ok") != ok0 {
		t.Fatalf("after two limits %v, after one %v, without %v", after("2", "ok")-ok2, after("1", "rate_limited")-limited1, after("0", "ok")-ok0)
	}
	if id.served() != 6 {
		t.Fatalf("served %d", id.served())
	}
	sum := func() float64 {
		var m dto.Metric
		if err := metrics.IdentityRequests.WithLabelValues("test").(prometheus.Histogram).Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetHistogram().GetSampleSum()
	}
	before := sum()
	pool.Retire(id, "test")
	if n := sum() - before; n != 6 {
		t.Fatalf("%v requests at retirement", n)
	}
}
