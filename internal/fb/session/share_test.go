package session

import (
	"context"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
)

func TestParts(t *testing.T) {
	for _, c := range []struct {
		needs map[string]int
		total int
		want  map[string]int
	}{
		{map[string]int{"post": 240, "page": 240, "thread": 240}, 100, map[string]int{"page": 33, "post": 33, "thread": 34}},
		{map[string]int{"post": 240, "page": 15, "thread": 240}, 101, map[string]int{"page": 15, "post": 43, "thread": 43}},
		{map[string]int{"post": 10, "page": 0, "thread": 20}, 100, map[string]int{"page": 0, "post": 10, "thread": 20}},
		{map[string]int{"post": 5}, 0, map[string]int{"post": 0}},
	} {
		if got := parts(c.needs, c.total); !maps.Equal(got, c.want) {
			t.Errorf("%d for %v: %v, want %v", c.total, c.needs, got, c.want)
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

func newSharer(t *testing.T, store Store, tasks int) *sharer {
	t.Helper()
	pool, _ := storePool(t, store, storeExits...)
	pool.cfg.ResumeByNeed, pool.cfg.Share, pool.cfg.MaxPerTier, pool.cfg.Uses = true, true, 60, 60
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
// their part while all work, no session is lost or used twice, and what one
// no longer needs goes to those that do.
func TestSessionsAreShared(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	spare(t, store, 30, time.Now())
	post := newSharer(t, store, 50)
	look(t, 2, post)
	if post.has() != 30 {
		t.Fatalf("alone: %d of 30", post.has())
	}
	thread, page := newSharer(t, store, 50), newSharer(t, store, 50)
	look(t, 6, post, thread, page)
	near := func(s *sharer, want int) bool { return s.has() >= want-1 && s.has() <= want+1 }
	if !near(post, 10) || !near(thread, 10) || !near(page, 10) {
		t.Fatalf("post %d, thread %d, page %d, want 10 each", post.has(), thread.has(), page.has())
	}
	page.stop()
	look(t, 3, post, thread, page)
	if page.has() < 9 {
		t.Fatalf("page passed its sessions on as soon as nothing waited: %d", page.has())
	}
	look(t, needLooks+4, post, thread, page)
	if page.has() > 1 || !near(post, 15) || !near(thread, 15) {
		t.Fatalf("post %d, thread %d, page %d, want 15, 15 and none", post.has(), thread.has(), page.has())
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
	post, thread := newSharer(t, store, 50), newSharer(t, store, 50)
	look(t, 1, post, thread)
	spare(t, store, 30, time.Now())
	look(t, 1, post)
	if post.has() != 15 {
		t.Fatalf("post took %d of 30, want its half", post.has())
	}
	look(t, 1, thread)
	if thread.has() != 15 {
		t.Fatalf("thread took %d, want the other half", thread.has())
	}
}

// Only sessions that work move: one resting after a rate limit, or that has
// failed since it last worked, stays, and a resting one doesn't count as had.
func TestSessionsThatRestStay(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	spare(t, store, 6, time.Now())
	post := newSharer(t, store, 0)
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
	thread := newSharer(t, store, 50)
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

// A crawler that dies after it passed sessions on leaves only those it kept.
// While Valkey is away, none leaves.
func TestPassedOnOnce(t *testing.T) {
	mr := miniredis.RunT(t)
	store := &RedisStore{R: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	spare(t, store, 6, time.Now())
	post := newSharer(t, store, 0)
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
