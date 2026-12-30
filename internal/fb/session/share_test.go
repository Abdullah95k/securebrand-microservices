package session

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
)

func TestParts(t *testing.T) {
	need := func(post, page, thread int) map[string]Need {
		return map[string]Need{"post": {Need: post, Weight: 6}, "page": {Need: page, Weight: 1}, "thread": {Need: thread, Weight: 3}}
	}
	for _, c := range []struct {
		name  string
		all   map[string]Need
		total int
		want  map[string]int
	}{
		{"by weight", need(240, 240, 240), 100, map[string]int{"post": 60, "page": 10, "thread": 30}},
		{"what one doesn't need", need(240, 2, 240), 47, map[string]int{"post": 30, "page": 2, "thread": 15}},
		{"what two don't need", need(10, 240, 0), 100, map[string]int{"post": 10, "page": 90}},
		{"one each", need(240, 240, 240), 3, map[string]int{"post": 1, "page": 1, "thread": 1}},
		{"the heavier first", need(240, 240, 240), 2, map[string]int{"post": 1, "thread": 1}},
		{"enough for all", need(3, 2, 1), 100, map[string]int{"post": 3, "page": 2, "thread": 1}},
		{"none", need(5, 5, 5), 0, map[string]int{}},
		{"an older version tells no weight", map[string]Need{"a": {Need: 9}, "b": {Need: 9, Weight: 1}, "c": {Need: 9, Weight: 2}}, 8, map[string]int{"a": 2, "b": 2, "c": 4}},
	} {
		if got := parts(c.all, c.total); !maps.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestPassOn(t *testing.T) {
	have := func(post, page, thread int) map[string]Need {
		return map[string]Need{"post": {Have: post}, "page": {Have: page}, "thread": {Have: thread}}
	}
	part := map[string]int{"post": 40, "page": 20, "thread": 40}
	for _, c := range []struct {
		name       string
		all        map[string]Need
		ready      int
		post, page int
	}{
		{"one has too many", have(75, 15, 10), 0, 35, 0},
		{"what lies ready is counted", have(75, 15, 10), 20, 15, 0},
		{"enough lies ready", have(75, 15, 10), 35, 0, 0},
		{"two have too many", have(60, 40, 0), 0, 20, 20},
		{"nearly even", have(43, 20, 37), 0, 0, 0},
		{"none short", have(75, 20, 40), 0, 0, 0},
	} {
		if post, page := passOn("post", c.all, part, c.ready), passOn("page", c.all, part, c.ready); post != c.post || page != c.page {
			t.Errorf("%s: post passes on %d, page %d, want %d and %d", c.name, post, page, c.post, c.page)
		}
	}
}

// sharer is a crawler whose tasks read all the time, until stop.
type sharer struct {
	*Pool
	stop func()
}

func newSharer(t *testing.T, store Store, tasks, weight int) *sharer {
	t.Helper()
	pool, _ := storePool(t, store, storeExits...)
	pool.cfg.ResumeByNeed, pool.cfg.Share, pool.cfg.MaxPerTier, pool.cfg.Uses, pool.cfg.Weight = true, true, 60, 60, weight
	pool.cfg.SessionWait = time.Minute
	for range storeExits { // no exit has a page load left for a new session
		id, err := pool.Acquire(context.Background(), "isp")
		if err != nil {
			t.Fatal(err)
		}
		pool.Retire(id, "test")
	}
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	for range tasks {
		go func() {
			for {
				id, err := pool.Acquire(ctx, "isp")
				if err != nil {
					return
				}
				time.Sleep(time.Millisecond)
				pool.Release(id)
			}
		}()
	}
	for deadline := time.Now().Add(5 * time.Second); pool.inLine("isp") < tasks && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	return &sharer{pool, stop}
}

func (s *sharer) has() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.all) // live counts one about to start too
}

// look lets every crawler look n times, with time between for tasks to end.
func look(t *testing.T, n int, all ...*sharer) {
	t.Helper()
	for range n {
		for _, s := range all {
			if err := s.share(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// After a restart the first crawler to look has every session. The others get
// their part by weight while all work, no session is lost or used twice, and
// what one no longer needs goes to those that do.
func TestSessionsAreShared(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	spare(t, store, 30, time.Now())
	page := newSharer(t, store, 50, 1)
	look(t, 2, page)
	if page.has() != 30 {
		t.Fatalf("alone: %d of 30", page.has())
	}
	post, thread := newSharer(t, store, 50, 6), newSharer(t, store, 50, 3)
	look(t, 8, page, post, thread)
	near := func(s *sharer, want int) bool { return s.has() >= want-1 && s.has() <= want+1 }
	if !near(post, 18) || !near(thread, 9) || !near(page, 3) {
		t.Fatalf("post %d, thread %d, page %d, want 18, 9 and 3", post.has(), thread.has(), page.has())
	}
	post.stop()
	look(t, 3, post, thread, page)
	if post.has() < 17 {
		t.Fatalf("post passed its sessions on as soon as nothing waited: %d", post.has())
	}
	look(t, needLooks+4, post, thread, page)
	if post.has() > 3 || !near(thread, 22) || !near(page, 7) {
		t.Fatalf("post %d, thread %d, page %d, want none, 22 and 7", post.has(), thread.has(), page.has())
	}
	seen := map[string]int{}
	for _, s := range []*sharer{post, thread, page} {
		s.stop()
		if err := s.sendLeaving(context.Background()); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		for id := range s.all {
			seen[id.ID]++
		}
		s.mu.Unlock()
	}
	given, err := store.Take(context.Background(), "isp", 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range given {
		seen[s.ID]++
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("session %s is in %d places", id, n)
		}
	}
	if len(seen) != 30 {
		t.Errorf("%d sessions, want the 30 there were", len(seen))
	}
}

// Of the sessions a stopped crawler left, one that needs many takes its part.
func TestSavedSessionsAreShared(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	post, thread := newSharer(t, store, 50, 2), newSharer(t, store, 50, 1)
	look(t, 1, post, thread)
	spare(t, store, 30, time.Now())
	look(t, 1, post)
	if post.has() != 20 {
		t.Fatalf("post took %d of 30, want its 20", post.has())
	}
	look(t, 1, thread)
	if thread.has() != 10 {
		t.Fatalf("thread took %d, want the other 10", thread.has())
	}
}

// Saved sessions that still rest are nobody's: they count toward no part, and
// no crawler takes them before their rest ends.
func TestSavedSessionsThatRestWait(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	post, thread := newSharer(t, store, 50, 2), newSharer(t, store, 50, 1)
	look(t, 1, post, thread)
	spare(t, store, 30, time.Now())
	snaps, err := store.TakeOrphans(ctx, "")
	if err != nil || len(snaps) != 1 {
		t.Fatal(len(snaps), err)
	}
	for i := range 18 {
		snaps[0].Sessions[i].RestUntil = time.Now().Add(10 * time.Minute)
	}
	leave(t, store, "old", snaps[0])
	look(t, 1, post)
	if post.has() != 8 {
		t.Fatalf("post took %d of the 12 that work, want its 8", post.has())
	}
	look(t, 3, thread, post)
	if post.has() != 8 || thread.has() != 4 {
		t.Fatalf("post %d, thread %d, want 8 and 4", post.has(), thread.has())
	}
	if raw, _ := mr.Get(store.snapKey("old")); strings.Count(raw, `"rest_until"`) != 18 || !mr.Exists(store.leaseKey("old")) {
		t.Fatalf("%d of 18 resting sessions kept", strings.Count(raw, `"rest_until"`))
	}
}

// Only sessions that work move: one resting after a rate limit, or that has
// failed since it last worked, stays, and a resting one doesn't count as had.
func TestSessionsThatRestStay(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	spare(t, store, 6, time.Now())
	post := newSharer(t, store, 0, 1)
	if n, err := post.Resume(context.Background(), 6); n != 6 || err != nil {
		t.Fatal(n, err)
	}
	for i, id := range post.idle["isp"] {
		switch i {
		case 0, 1:
			id.Record(detect.RateLimited)
		case 2:
			id.Record(detect.Transport)
		}
	}
	thread := newSharer(t, store, 50, 1)
	if n, _ := post.needs(); n["isp"].Have != 4 {
		t.Fatalf("%+v, want 4 that can work", n)
	}
	look(t, 3, thread, post)
	if post.has() != 3 || thread.has() != 3 {
		t.Fatalf("post %d, thread %d, want 3 and 3", post.has(), thread.has())
	}
	for _, id := range post.idle["isp"] {
		if id.canMove() {
			t.Errorf("%s could have moved", id.ID)
		}
	}
}

// A task's session that was limited stays too when it comes back, and one
// that works leaves. A crawler no task has asked yet tells what it has.
func TestReleasedSessionsArePassedOn(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	spare(t, store, 2, time.Now())
	pool, _ := storePool(t, store, storeExits...)
	if n, err := pool.Resume(ctx, 2); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if n, _ := pool.needs(); n["isp"] != (Need{Have: 2}) {
		t.Fatalf("told %+v, want 2 that nothing needs", n)
	}
	limited, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	works, err := pool.Acquire(ctx, "isp")
	if err != nil {
		t.Fatal(err)
	}
	pool.setPassOn(map[string]int{"isp": 2})
	limited.Record(detect.RateLimited)
	pool.Release(limited)
	pool.Release(works)
	if len(pool.idle["isp"]) != 1 || pool.idle["isp"][0] != limited || len(pool.leaving) != 1 || pool.leaving[0] != works {
		t.Fatalf("idle %v, leaving %v", pool.idle["isp"], pool.leaving)
	}
}

// Sessions that rest don't count toward what a crawler can use: one with few
// slots would else stop taking any once it holds that many resting ones.
func TestRestingSessionsLeaveRoom(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	spare(t, store, 12, time.Now())
	page := newSharer(t, store, 0, 1)
	page.cfg.Uses, page.cfg.MaxPerTier = 4, 10
	if n, err := page.Resume(context.Background(), 12); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	for _, id := range page.idle["isp"] {
		id.Record(detect.RateLimited)
	}
	if n, err := page.Resume(context.Background(), 12); n != 4 || err != nil {
		t.Fatalf("%d more (%v), want 4 for its 4 slots", n, err)
	}
	for _, id := range page.idle["isp"] {
		id.Record(detect.RateLimited)
	}
	if n, err := page.Resume(context.Background(), 12); n != 2 || err != nil {
		t.Fatalf("%d more (%v), want 2 up to the cap", n, err)
	}
}

// A crawler that dies after it passed sessions on leaves only those it kept.
// While Valkey is away, none leaves.
func TestPassedOnOnce(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	spare(t, store, 6, time.Now())
	post := newSharer(t, store, 0, 1)
	if n, err := post.Resume(ctx, 6); n != 6 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := post.Checkpoint(ctx); n != 6 || err != nil {
		t.Fatal(n, err)
	}
	post.setPassOn(map[string]int{"isp": 4})
	if n, err := post.Checkpoint(ctx); n != 6 || err != nil || len(post.idle["isp"]) != 2 {
		t.Fatalf("%d saved (%v), %d idle: those set aside are still this crawler's", n, err, len(post.idle["isp"]))
	}
	mr.SetError("away")
	if err := post.sendLeaving(ctx); err == nil || post.has() != 6 || len(post.idle["isp"]) != 6 {
		t.Fatalf("without Valkey: %v, %d left", err, post.has())
	}
	mr.SetError("")
	post.setPassOn(map[string]int{"isp": 4})
	gone, cancel := context.WithCancel(ctx)
	cancel() // the crawler stops
	if err := post.sendLeaving(gone); err != nil || post.has() != 2 {
		t.Fatalf("%v, %d left", err, post.has())
	}
	mr.FastForward(checkpointLease + time.Second) // it died
	left, err := store.TakeOrphans(ctx, "me")
	if err != nil || len(left) != 1 || len(left[0].Sessions) != 2 {
		t.Fatalf("left %+v: %v", left, err)
	}
	if s, err := store.Take(ctx, "isp", 10); err != nil || len(s) != 4 {
		t.Fatalf("passed on %d: %v", len(s), err)
	}
}

// What crawlers tell, and the sessions they pass on, on Valkey itself.
func TestShareStoreOnValkey(t *testing.T) {
	addr := os.Getenv("FBS_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("FBS_TEST_REDIS_ADDR not set")
	}
	ctx := context.Background()
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: addr}), NS: fmt.Sprintf("t%d.", time.Now().UnixNano())}
	if s, err := store.Take(ctx, "isp", 3); err != nil || len(s) != 0 {
		t.Fatal(s, err)
	}
	if err := store.Give(ctx, "isp", []Saved{{ID: "a", SavedAt: time.Now()}, {ID: "old", SavedAt: time.Now().Add(-13 * time.Hour)}, {ID: "b", SavedAt: time.Now()}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Tell(ctx, "gone", map[string]Need{"isp": {Have: 9}}, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Tell(ctx, "stopped", map[string]Need{"isp": {Have: 9}}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(ctx, "stopped"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	all, ready, err := store.Tell(ctx, "me", map[string]Need{"isp": {Have: 1, Need: 2}}, time.Minute)
	if err != nil || len(all) != 1 || all["me"]["isp"] != (Need{Have: 1, Need: 2}) || ready["isp"] != 3 {
		t.Fatalf("%v, %v ready: %v", all, ready, err)
	}
	if s, err := store.Take(ctx, "isp", 2); err != nil || len(s) != 1 || s[0].ID != "a" {
		t.Fatalf("%+v: %v, want a, and not the one too old", s, err)
	}
	if s, err := store.Take(ctx, "isp", 2); err != nil || len(s) != 1 || s[0].ID != "b" {
		t.Fatalf("%+v: %v, want b", s, err)
	}
}
