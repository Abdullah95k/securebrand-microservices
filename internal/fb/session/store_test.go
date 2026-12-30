package session

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/htmlx"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
)

var storeExits = []string{"http://u:secret@203.0.113.10:8000", "http://u:secret@198.51.100.10:8000", "http://u:secret@192.0.2.10:8000"}

func storePool(t *testing.T, store Store, endpoints ...string) (*Pool, *proxy.Pool) {
	t.Helper()
	proxies, err := proxy.New(config.Proxy{
		Tiers:     []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: endpoints}},
		PageLoads: config.PageLoads{Interval: 2 * time.Minute, Backoff: 15 * time.Minute, MaxBackoff: 2 * time.Hour},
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
		MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: 8, Store: store}, proxies,
		fps, func(transport.Options) (transport.Doer, error) { return transport.NewStd(time.Second), nil })
	if err != nil {
		t.Fatal(err)
	}
	return pool, proxies
}

// leave stores a stopped crawler's snapshot, free to take.
func leave(t *testing.T, store *RedisStore, owner string, snap Snapshot) {
	t.Helper()
	ctx := context.Background()
	snap.Owner = owner
	if err := store.Checkpoint(ctx, owner, snap, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(ctx, owner); err != nil {
		t.Fatal(err)
	}
}

// idleByID finds a resumed identity.
func idleByID(p *Pool, tier, id string) *Identity {
	for _, i := range p.idle[tier] {
		if i.ID == id {
			return i
		}
	}
	return nil
}

// A crawler that stops saves its sessions (idle or in use) and its exits'
// page-load pauses; the next one resumes them: the same session on the same
// exit, with its tokens and cookies, and no page load. Retired sessions and
// sessions without tokens are not saved, and the proxy's credentials never
// are.
func TestSessionsResumeAfterARestart(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	base, _ := url.Parse("https://www.facebook.com")

	before, _ := storePool(t, store, storeExits...)
	good, _ := before.Acquire(ctx, "isp")
	walled, _ := before.Acquire(ctx, "isp")
	busy, err := before.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	tokens := htmlx.Tokens{LSD: "lsd-1", DTSG: "dtsg-1"}
	good.SetTokens(tokens)
	good.Doer.SetCookie(base, "datr", "datr-1")
	good.NextReq()
	Outcome(good, detect.OK)
	walled.SetTokens(htmlx.Tokens{LSD: "lsd-2"})
	PageOutcome(walled, detect.LoginWall)      // retired, and its exit pauses page loads
	busy.SetTokens(htmlx.Tokens{LSD: "lsd-3"}) // still in use when the crawler stops
	before.Release(good)
	before.Release(walled)
	if len(before.all) != 2 {
		t.Fatalf("a retired identity is still tracked: %d", len(before.all))
	}
	if n, err := before.Save(ctx); err != nil || n != 2 {
		t.Fatalf("saved %d: %v", n, err)
	}
	if before.live["isp"] != 0 || len(before.idle["isp"]) != 0 || len(before.all) != 0 {
		t.Fatalf("saved identities stay in the pool: live=%d idle=%d", before.live["isp"], len(before.idle["isp"]))
	}
	if strings.Contains(mr.Dump(), "secret") {
		t.Fatal("the proxy's credentials are saved")
	}

	after, proxies := storePool(t, store, storeExits...)
	if n, err := after.Resume(ctx, 100); err != nil || n != 2 {
		t.Fatalf("resumed %d: %v", n, err)
	}
	if mr.Exists(store.snapKey(before.owner)) {
		t.Fatal("a taken snapshot (cookies, tokens) stays in Redis")
	}
	got := idleByID(after, "isp", good.ID)
	if got == nil || idleByID(after, "isp", busy.ID) == nil || after.live["isp"] != 2 || len(after.all) != 2 {
		t.Fatalf("resumed %d sessions, live %d", len(after.idle["isp"]), after.live["isp"])
	}
	if got.Endpoint != good.Endpoint || got.Tokens() != tokens || got.SessionParam() != good.SessionParam() {
		t.Fatalf("resumed on %s with %+v, want %s", got.Endpoint.Exit, got.Tokens(), good.Endpoint.Exit)
	}
	if c := got.Doer.Cookie(base, "datr"); c != "datr-1" {
		t.Fatalf("cookie %q", c)
	}
	if got.NextReq() != "2" || got.requests != 1 || got.maxRequests != good.maxRequests {
		t.Fatalf("the session's counters restart: requests=%d max=%d", got.requests, got.maxRequests)
	}
	if got.TakeReservation() {
		t.Fatal("a resumed session holds a page load")
	}
	if ok, why := proxies.PageLoad(walled.Endpoint); ok || why != "backoff" {
		t.Fatalf("the walled exit loads a page after a restart: %v %q", ok, why)
	}
	if ok, why := proxies.PageLoad(busy.Endpoint); ok || why != "paced" {
		t.Fatalf("an exit that just loaded a page loads another after a restart: %v %q", ok, why)
	}
	// Its outcomes reach its exit like any identity's.
	PageOutcome(got, detect.LoginWall)
	if ok, why := proxies.PageLoad(got.Endpoint); ok || why != "backoff" {
		t.Fatalf("a resumed session's walled page load leaves its exit loading pages: %v %q", ok, why)
	}

	// Each snapshot is taken once, its pacing too: a later start never
	// re-applies it over what page loads showed since.
	again, againProxies := storePool(t, store, storeExits...)
	if n, _ := again.Resume(ctx, 100); n != 0 {
		t.Fatalf("a saved session resumed twice: %d", n)
	}
	if ok, _ := againProxies.PageLoad(walled.Endpoint); !ok {
		t.Fatal("the exits' saved pacing is restored twice")
	}

	// A session whose exit is no longer configured is dropped.
	leave(t, store, "old", Snapshot{SavedAt: time.Now(), Sessions: []Saved{{ID: good.ID, Tier: "isp", Exit: good.Endpoint.Exit,
		Profile: "chrome_146", Tokens: tokens, SavedAt: time.Now()}}})
	other, _ := storePool(t, store, "http://u:secret@192.0.2.99:8000")
	if n, err := other.Resume(ctx, 100); err != nil || n != 0 || other.live["isp"] != 0 {
		t.Fatalf("resumed %d on another exit: %v", n, err)
	}
}

// A running crawler checkpoints its sessions, in use or idle, under a
// lease: no other crawler takes them while it runs, nor does it take its
// own. One that dies without saving leaves its last checkpoint, free once
// its lease ends.
func TestCheckpointsOutliveACrawlerThatDies(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	dies, _ := storePool(t, store, storeExits...)
	inUse, err := dies.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	inUse.SetTokens(htmlx.Tokens{LSD: "lsd-1"})
	if n, err := dies.Checkpoint(ctx); err != nil || n != 1 {
		t.Fatalf("checkpointed %d: %v", n, err)
	}
	next, _ := storePool(t, store, storeExits...)
	if n, _ := next.Resume(ctx, 100); n != 0 {
		t.Fatal("a running crawler's sessions are taken")
	}
	mr.FastForward(checkpointLease + time.Second)
	if n, _ := dies.Resume(ctx, 100); n != 0 {
		t.Fatal("a crawler takes its own checkpoint")
	}
	if n, err := next.Resume(ctx, 100); err != nil || n != 1 || idleByID(next, "isp", inUse.ID) == nil {
		t.Fatalf("resumed %d from a crawler that died: %v", n, err)
	}

	// RunCheckpoint keeps checkpointing until it stops.
	runs, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- next.RunCheckpoint(runs, 10*time.Millisecond) }()
	key := store.snapKey(next.owner)
	for deadline := time.Now().Add(5 * time.Second); !mr.Exists(key) && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if !mr.Exists(key) || !mr.Exists(store.leaseKey(next.owner)) {
		t.Fatal("no checkpoint under a lease")
	}
}

// Sessions resume up to the tier's cap, and only for the fingerprint they
// were made with.
func TestResumeKeepsToTheCapAndTheProfile(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	var saved []Saved
	for i := range storeExits {
		saved = append(saved, Saved{ID: fmt.Sprint("id-", i), Tier: "isp", Exit: fmt.Sprint("isp#", i+1), ExitTag: proxy.EndpointTag(storeExits[i]),
			Profile: "chrome_146", Tokens: htmlx.Tokens{LSD: "x"}, SavedAt: time.Now()})
	}
	saved[0].Profile = "firefox"
	leave(t, store, "old", Snapshot{SavedAt: time.Now(), Sessions: saved})
	pool, _ := storePool(t, store, storeExits...)
	pool.cfg.MaxPerTier = 1
	if n, err := pool.Resume(ctx, 100); err != nil || n != 1 || pool.live["isp"] != 1 || pool.idle["isp"][0].ID != "id-1" {
		t.Fatalf("resumed %d (live %d): %v", n, pool.live["isp"], err)
	}
}

// Sessions of a snapshot past SavedSessionTTL are not resumed (its pauses
// still count), nor are a gateway's (its sticky session expires).
func TestSavedSessionsThatCannotResume(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	s := Saved{ID: "id-1", Tier: "isp", Exit: "isp#1", ExitTag: proxy.EndpointTag(storeExits[0]), Profile: "chrome_146", Tokens: htmlx.Tokens{LSD: "x"}}
	leave(t, store, "old", Snapshot{SavedAt: time.Now().Add(-SavedSessionTTL - time.Minute), Sessions: []Saved{s},
		Exits: map[string]proxy.ExitState{s.Exit: {PausedUntil: time.Now().Add(time.Hour)}}})
	got, err := store.TakeOrphans(ctx, "me")
	if err != nil || len(got) != 1 || len(got[0].Sessions) != 0 || len(got[0].Exits) != 1 {
		t.Fatalf("%+v %v", got, err)
	}

	base, _ := url.Parse("https://www.facebook.com")
	gw := newIdentity("g", proxy.Endpoint{Tier: "res", URL: "http://u:p@gw.example:7777", SessionID: "s"}, Fingerprint{}, transport.NewStd(time.Second), base, 1, 1, 0)
	gw.SetTokens(htmlx.Tokens{LSD: "x"})
	if _, ok := gw.saved(); ok {
		t.Fatal("a gateway session is saved")
	}
	direct := newIdentity("d", proxy.Endpoint{Tier: "direct"}, Fingerprint{}, transport.NewStd(time.Second), base, 1, 1, 0)
	if _, ok := direct.saved(); ok {
		t.Fatal("a session without tokens is saved")
	}
	direct.SetTokens(htmlx.Tokens{LSD: "x"})
	if _, ok := direct.saved(); !ok {
		t.Fatal("a direct session is not saved")
	}
	direct.markRetired("unhealthy")
	if _, ok := direct.saved(); ok {
		t.Fatal("a retired session is saved")
	}
}

// A crawler resumes the sessions of one that stops after it started (a
// rolling update starts the new pod first), and keeps a snapshot past the
// longest pause it holds.
func TestSessionsSavedLaterResume(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()}), NS: "t."}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, _ := storePool(t, store, storeExits...)
	if n, err := pool.Resume(ctx, 100); err != nil || n != 0 {
		t.Fatalf("%d %v", n, err)
	}
	go func() { _ = pool.RunResume(ctx, 10*time.Millisecond) }()
	s := Saved{ID: "id-1", Tier: "isp", Exit: "isp#1", ExitTag: proxy.EndpointTag(storeExits[0]), Profile: "chrome_146", Tokens: htmlx.Tokens{LSD: "x"},
		SavedAt: time.Now()}
	if err := store.Checkpoint(ctx, "old", Snapshot{Owner: "old", SavedAt: time.Now(), Sessions: []Saved{s},
		Exits: map[string]proxy.ExitState{s.Exit: {PausedUntil: time.Now().Add(48 * time.Hour)}}}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if ttl := mr.TTL("{t.fbs:sessions}:snap:old"); ttl < 48*time.Hour {
		t.Fatalf("the snapshot expires before its pause ends: %s", ttl)
	}
	if err := store.Release(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	id, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); id.ID != "id-1" && time.Now().Before(deadline); {
		pool.Release(id)
		time.Sleep(20 * time.Millisecond)
		id, _ = pool.Acquire(ctx, "isp")
	}
	if id.ID != "id-1" {
		t.Fatal("a session saved after the start is not resumed")
	}
}

// spare stores n sessions a stopped crawler left, on storeExits in turn.
func spare(t *testing.T, store *RedisStore, n int, at time.Time) {
	t.Helper()
	var saved []Saved
	for i := range n {
		e := i % len(storeExits)
		saved = append(saved, Saved{ID: fmt.Sprint("id-", i), Tier: "isp", Exit: fmt.Sprint("isp#", e+1), ExitTag: proxy.EndpointTag(storeExits[e]),
			Profile: "chrome_146", Tokens: htmlx.Tokens{LSD: "x"}, SavedAt: at})
	}
	leave(t, store, "old", Snapshot{SavedAt: at, Final: true, Sessions: saved})
}

// A crawler takes only the sessions its tasks can use. The rest stay in the
// store for the others, as old as they were.
func TestResumeLeavesWhatItCannotUse(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	at := time.Now().Add(-11 * time.Hour).Round(0)
	spare(t, store, 6, at)
	resume := func(p *Pool, n, want int) {
		t.Helper()
		if got, err := p.Resume(ctx, n); err != nil || got != want {
			t.Fatalf("resumed %d, want %d: %v", got, want, err)
		}
	}
	small, _ := storePool(t, store, storeExits...)
	small.cfg.Uses = 2
	resume(small, 0, 0)
	resume(small, 100, 2)
	resume(small, 100, 0) // full
	large, _ := storePool(t, store, storeExits...)
	resume(large, 1, 1)
	left, err := store.TakeOrphans(ctx, "me")
	if err != nil || len(left) != 1 || len(left[0].Sessions) != 3 || !left[0].SavedAt.Equal(at) || !left[0].Final {
		t.Fatalf("left %+v: %v", left, err)
	}
	leave(t, store, "old", left[0])
	resume(large, 100, 3)
	resume(large, 100, 0)
	seen := map[string]bool{}
	for _, p := range []*Pool{small, large} {
		for _, id := range p.idle["isp"] {
			seen[id.ID] = true
		}
	}
	if len(seen) != 6 {
		t.Fatalf("sessions in use: %v", seen)
	}
}

// With ResumeByNeed a running crawler takes a saved session only for a task
// that waits for one.
func TestResumeByNeed(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, _ := storePool(t, store, storeExits...)
	pool.cfg.ResumeByNeed, pool.cfg.Uses = true, 5
	for range storeExits { // every exit has loaded its page
		if _, err := pool.Acquire(ctx, "isp"); err != nil {
			t.Fatal(err)
		}
	}
	spare(t, store, 6, time.Now())
	go func() { _ = pool.RunResume(ctx, 10*time.Millisecond) }()
	live := func() int {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return pool.live["isp"]
	}
	time.Sleep(200 * time.Millisecond)
	if n := live(); n != 3 {
		t.Fatalf("%d live although nothing waits", n)
	}
	id, err := pool.Acquire(ctx, "isp")
	if err != nil || !strings.HasPrefix(id.ID, "id-") || live() > 4 {
		t.Fatalf("a waiting task: %+v (%d live): %v", id, live(), err)
	}
	// Two more wait, and there is room for one.
	short, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	res := make(chan error, 2)
	for range 2 {
		go func() { _, err := pool.AcquireForPageLoad(short, "isp"); res <- err }()
	}
	<-res
	<-res
	if n := live(); n != 5 {
		t.Fatalf("%d live, want as many as the tasks can use", n)
	}
	left, err := store.TakeOrphans(ctx, "me")
	if err != nil || len(left) != 1 || len(left[0].Sessions) != 4 {
		t.Fatalf("left %+v: %v", left, err)
	}
}

// A restart takes nothing off a session's rate limits in a row, nor off its
// rest: until it ends the session waits in the store, for the crawler that
// needs one then. The next limit goes on where the last one was.
func TestRestsOutliveARestart(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	before, _ := storePool(t, store, storeExits...)
	limited, _ := before.Acquire(ctx, "isp")
	works, err := before.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []*Identity{limited, works} {
		id.SetTokens(htmlx.Tokens{LSD: "lsd-" + id.ID})
	}
	for range 4 {
		Outcome(limited, detect.RateLimited)
	}
	limited.cooldown = time.Now().Add(3 * time.Minute) // of its 8
	Outcome(works, detect.RateLimited)
	Outcome(works, detect.OK)
	works.cooldown = time.Time{}
	if n, err := before.Save(ctx); err != nil || n != 2 {
		t.Fatalf("saved %d: %v", n, err)
	}

	after, _ := storePool(t, store, storeExits...)
	if n, err := after.Resume(ctx, 100); err != nil || n != 1 || idleByID(after, "isp", works.ID) == nil {
		t.Fatalf("resumed %d (%v), want the one that works", n, err)
	}
	if got := idleByID(after, "isp", works.ID); got.AfterRest() || got.maxBlocks != MaxRateLimits {
		t.Fatalf("the one that works has %d limits, of %d", got.consecBlocks, got.maxBlocks)
	}
	// Nobody takes the other out of the store, and puts it back, meanwhile.
	if ttl := mr.TTL(store.leaseKey(before.owner)); ttl < 2*time.Minute || ttl > 3*time.Minute {
		t.Fatalf("the resting session is kept for %s, want the 3 minutes its rest takes", ttl)
	}
	if n, err := after.Resume(ctx, 100); err != nil || n != 0 {
		t.Fatalf("%d taken before the rest ended: %v", n, err)
	}

	// Its rest ends: the snapshot as it would be read then.
	snap := Snapshot{SavedAt: time.Now()}
	s, _ := limited.saved()
	s.RestUntil = time.Now().Add(-time.Second)
	snap.Sessions = []Saved{s}
	mr.Del(store.leaseKey(before.owner))
	leave(t, store, before.owner, snap)
	if n, err := after.Resume(ctx, 100); err != nil || n != 1 {
		t.Fatalf("resumed %d after the rest: %v", n, err)
	}
	got := idleByID(after, "isp", limited.ID)
	if !got.works() || !got.AfterRest() {
		t.Fatal("the session doesn't work after its rest, or forgot why it rested")
	}
	Outcome(got, detect.RateLimited)
	if wait := time.Until(got.cooldown); wait < 14*time.Minute || wait > 15*time.Minute {
		t.Fatalf("the fifth limit in a row rests %s, want 15m", wait)
	}
	for range 3 {
		if got.RetireReason() != "" {
			t.Fatal("closed early")
		}
		Outcome(got, detect.RateLimited)
	}
	if got.RetireReason() != "blocked" {
		t.Fatal("the eighth limit in a row, counted across the restart, doesn't close it")
	}
}

// What a crawler of before 30 December saved doesn't say how many rate limits
// a session had: the second in a row closes it, also after another restart.
// An answer makes it like any other.
func TestSessionsOfUnknownPastCloseSooner(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	spare(t, store, 3, time.Now())
	if raw, err := mr.Get(store.snapKey("old")); err != nil || strings.Contains(raw, "limits") || strings.Contains(raw, "rest_until") {
		t.Fatalf("the snapshot isn't an old one: %v %s", err, raw)
	}
	pool, _ := storePool(t, store, storeExits...)
	if n, err := pool.Resume(ctx, 3); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	ids := pool.idle["isp"]
	refused, answered, untried := ids[0], ids[1], ids[2]
	Outcome(refused, detect.RateLimited)
	if wait := time.Until(refused.cooldown); refused.RetireReason() != "" || wait > time.Minute || wait < 50*time.Second {
		t.Fatalf("after one limit: %q, rests %s", refused.RetireReason(), wait)
	}
	Outcome(answered, detect.OK)
	for range MaxRateLimits - 1 {
		Outcome(answered, detect.RateLimited)
	}
	if answered.RetireReason() != "" {
		t.Fatal("one that answered closes early")
	}
	refused.cooldown, answered.cooldown = time.Time{}, time.Time{}
	if n, err := pool.Save(ctx); err != nil || n != 3 {
		t.Fatal(n, err)
	}

	next, _ := storePool(t, store, storeExits...)
	if n, err := next.Resume(ctx, 3); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	for id, more := range map[string]int{refused.ID: 1, answered.ID: 1, untried.ID: 2} {
		got := idleByID(next, "isp", id)
		for i := range more {
			if got.RetireReason() != "" {
				t.Fatalf("closed after %d more limits, want %d", i, more)
			}
			Outcome(got, detect.RateLimited)
		}
		if got.RetireReason() != "blocked" {
			t.Fatalf("not closed after %d more limits", more)
		}
	}
}
