package jobs

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestAccountingSurvivesDuplicatesAndRetries(t *testing.T) {
	mr := miniredis.RunT(t)
	r := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	tr := New(r)
	ctx := context.Background()

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(tr.Spawn(ctx, "j1", "root"))
	// root spawns two children (and a duplicate spawn of one of them).
	must(tr.Spawn(ctx, "j1", "a", "b"))
	must(tr.Spawn(ctx, "j1", "a"))
	if p, _ := tr.Done(ctx, "j1", "root", map[string]int64{"posts": 2}); p != 2 {
		t.Fatalf("pending after root = %d", p)
	}
	// Redelivered root: no double counting.
	if p, _ := tr.Done(ctx, "j1", "root", map[string]int64{"posts": 2}); p != 2 {
		t.Fatalf("pending after duplicate root = %d", p)
	}
	if _, err := tr.Done(ctx, "j1", "a", nil); err != nil {
		t.Fatal(err)
	}
	if ready, _ := tr.ReadyToFinalize(ctx, 10); len(ready) != 0 {
		t.Fatalf("job finalised early: %v", ready)
	}
	if p, _ := tr.Done(ctx, "j1", "b", map[string]int64{"comments": 5}); p != 0 {
		t.Fatalf("pending at end = %d", p)
	}
	ready, _ := tr.ReadyToFinalize(ctx, 10)
	if len(ready) != 1 || ready[0] != "j1" {
		t.Fatalf("finalize set = %v", ready)
	}
	// Still there until finalised.
	if again, _ := tr.ReadyToFinalize(ctx, 10); len(again) != 1 {
		t.Fatalf("finalize set after a read = %v", again)
	}
	must(tr.Finalized(ctx, "j1"))
	if left, _ := tr.ReadyToFinalize(ctx, 10); len(left) != 0 {
		t.Fatalf("finalize set after Finalized = %v", left)
	}
	st, _ := tr.Status(ctx, "j1")
	if st.Counters["posts"] != 2 || st.Counters["comments"] != 5 || st.Spawned != 3 || st.Done != 3 {
		t.Fatalf("status = %+v", st)
	}
	if _, err := tr.Done(ctx, "j1", "never-spawned", nil); err == nil {
		t.Fatal("done for an unspawned task must fail")
	}
}

func TestPostStates(t *testing.T) {
	mr := miniredis.RunT(t)
	tr := New(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	ctx := context.Background()
	_, _ = tr.SetPost(ctx, "j", 7, 1700000000, 40, PostPending)
	_ = tr.UpdatePostState(ctx, "j", 7, PostComplete)
	ps, err := tr.Posts(ctx, "j")
	if err != nil || len(ps) != 1 || ps[0].State != PostComplete || ps[0].Reported != 40 {
		t.Fatalf("posts = %+v %v", ps, err)
	}
	// The timeline reaching a post the job already collected keeps its
	// state, takes the newer count and says so.
	if collected, err := tr.SetPost(ctx, "j", 7, 1700000000, 41, PostPending); err != nil || !collected {
		t.Fatalf("SetPost on a collected post: %v, %v", collected, err)
	}
	if ps, _ := tr.Posts(ctx, "j"); ps[0].State != PostComplete || ps[0].Reported != 41 {
		t.Fatalf("a collected post became %+v", ps[0])
	}
	// A pending post can be recorded again.
	if collected, _ := tr.SetPost(ctx, "j", 8, 1700000000, 3, PostPending); collected {
		t.Fatal("a new post reported as collected")
	}
	_, _ = tr.SetPost(ctx, "j", 8, 1700000000, 5, PostSkipped)
	for _, p := range func() []PostState { ps, _ := tr.Posts(ctx, "j"); return ps }() {
		if p.PostID == 8 && (p.State != PostSkipped || p.Reported != 5) {
			t.Fatalf("post 8 = %+v", p)
		}
	}
}

func TestFullPasses(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	tr := New(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	job := "job-1"
	start := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	created := time.Date(2026, 9, 1, 8, 0, 0, 0, time.UTC)

	if err := tr.BeginPass(ctx, job, "lineage-a", 42, start); err != nil {
		t.Fatal(err)
	}
	// A retried root keeps the first start.
	if err := tr.BeginPass(ctx, job, "lineage-a", 42, start.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	// A second lineage of the same post that never ends its pass.
	if err := tr.BeginPass(ctx, job, "lineage-b", 42, start); err != nil {
		t.Fatal(err)
	}
	if err := tr.BeginPass(ctx, job, "lineage-c", 7, start); err != nil {
		t.Fatal(err)
	}
	if in, err := tr.InPass(ctx, job, "lineage-a"); err != nil || !in {
		t.Fatalf("lineage-a in pass = %v, %v", in, err)
	}
	if in, _ := tr.InPass(ctx, job, "lineage-z"); in {
		t.Fatal("lineage-z was never begun")
	}
	// A retried page appends the same comments again.
	for _, ids := range [][]int64{{1, 2, 3}, {3, 4}, {3, 4}, {1 << 62}} {
		var cs []SeenComment
		for _, id := range ids {
			cs = append(cs, SeenComment{ID: id, Replies: id % 3})
		}
		if err := tr.AddSeen(ctx, job, 42, cs); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.EndPass(ctx, job, "lineage-a", 42, created, 9); err != nil {
		t.Fatal(err)
	}
	if err := tr.EndPass(ctx, job, "lineage-z", 42, created, 9); err == nil {
		t.Fatal("ending a pass that never began must fail")
	}

	done, posts, err := tr.Passes(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if len(done) != 1 || done[0].PostID != 42 || !done[0].PostCreated.Equal(created) || !done[0].Start.Equal(start) || done[0].Reported != 9 {
		t.Fatalf("passes %+v", done)
	}
	if len(posts) != 2 {
		t.Fatalf("posts with seen lists %v, want 42 and 7", posts)
	}
	seen, err := tr.Seen(ctx, job, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 5 {
		t.Fatalf("seen %v", seen)
	}
	for _, id := range []int64{1, 2, 3, 4, 1 << 62} {
		if r, ok := seen[id]; !ok || r != id%3 {
			t.Fatalf("id %d: seen %v with %d replies (%v)", id, ok, r, seen)
		}
	}

	if err := tr.ClearPasses(ctx, job, posts); err != nil {
		t.Fatal(err)
	}
	done, posts, _ = tr.Passes(ctx, job)
	seen, _ = tr.Seen(ctx, job, 42)
	if len(done) != 0 || len(posts) != 0 || len(seen) != 0 {
		t.Fatalf("after clear: %v %v %v", done, posts, seen)
	}
}

// How far a job's timeline scan looked: the coverage record's window. A
// stretch it may not have read is never claimed.
func TestWindow(t *testing.T) {
	r := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	tr := New(r)
	ctx := context.Background()
	base := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	ago := func(hours ...int) (out []time.Time) {
		for _, h := range hours {
			out = append(out, base.Add(-time.Duration(h)*time.Hour))
		}
		return out
	}
	type page struct {
		posts, pinned []time.Time
		end           bool
	}
	for name, c := range map[string]struct {
		pages    []page
		from, to int // hours ago; -1: no window
	}{
		"nothing read":               {nil, -1, -1},
		"no post on the timeline":    {[]page{{end: true}}, -1, -1},
		"one page, more follow":      {[]page{{posts: ago(1, 2, 3, 4)}}, 2, 1},
		"read to the end":            {[]page{{posts: ago(1, 2, 3)}, {posts: ago(4, 5), end: true}}, 5, 1},
		"an old post out of order":   {[]page{{posts: ago(1, 2, 900, 3)}}, 2, 1},
		"two of them at the end":     {[]page{{posts: ago(1, 2, 900, 800)}}, 2, 1},
		"a page of one post":         {[]page{{posts: ago(1, 2, 3, 4)}, {posts: ago(5)}}, 3, 1},
		"an old pinned post":         {[]page{{posts: ago(5, 6, 7), pinned: ago(5000)}}, 5, 5},
		"a new pinned post":          {[]page{{posts: ago(5, 6, 7), pinned: ago(1)}}, 5, 1},
		"a page read again":          {[]page{{posts: ago(1, 2, 3)}, {posts: ago(4, 5, 6)}, {posts: ago(4, 5, 6)}}, 4, 1},
		"the last page has no posts": {[]page{{posts: ago(1, 2, 3)}, {end: true}}, 3, 1},
	} {
		for _, p := range c.pages {
			if err := tr.Looked(ctx, name, p.posts, p.pinned, p.end); err != nil {
				t.Fatal(err)
			}
		}
		from, to, err := tr.Window(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		if c.from < 0 {
			if !from.IsZero() || !to.IsZero() {
				t.Errorf("%s: window %s to %s, want none", name, from, to)
			}
			continue
		}
		if want := ago(c.from, c.to); !from.Equal(want[0]) || !to.Equal(want[1]) {
			t.Errorf("%s: window %s to %s, want %s to %s", name, from, to, want[0], want[1])
		}
	}
	if err := tr.Expire(ctx, "read to the end", time.Minute); err != nil {
		t.Fatal(err)
	}
	if d := r.TTL(ctx, key("read to the end", "looked")).Val(); d > time.Minute {
		t.Errorf("a finished job's window stays for %s", d)
	}
}

// A post read as far as the job's comment cap keeps that when the timeline
// reaches it later in the same job.
func TestCappedPostIsNotReadAgain(t *testing.T) {
	tr := New(redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()}))
	ctx := context.Background()
	if _, err := tr.SetPost(ctx, "j", 7, 100, 50, PostPending); err != nil {
		t.Fatal(err)
	}
	if err := tr.UpdatePostState(ctx, "j", 7, PostCapped); err != nil {
		t.Fatal(err)
	}
	if collected, err := tr.SetPost(ctx, "j", 7, 100, 50, PostPending); err != nil || !collected {
		t.Fatalf("collected %v, %v", collected, err)
	}
	if ps, err := tr.Posts(ctx, "j"); err != nil || len(ps) != 1 || ps[0].State != PostCapped {
		t.Fatalf("%+v, %v", ps, err)
	}
}

// The job's last reading of each post: a later one replaces it, and the
// mark that it found too few comments.
func TestReads(t *testing.T) {
	mr := miniredis.RunT(t)
	tr := New(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	ctx := context.Background()
	at := time.Date(2026, 12, 25, 9, 0, 0, 123456000, time.UTC)
	want := func(when string, w map[int64]Read) {
		t.Helper()
		got, err := tr.Reads(ctx, "j")
		if err != nil || !maps.Equal(got, w) {
			t.Fatalf("%s: %v %v, want %v", when, got, err, w)
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	want("none", map[int64]Read{})
	must(tr.ReadBegan(ctx, "j", at))
	want("no post", map[int64]Read{})
	must(tr.ReadBegan(ctx, "j", at, 1, 2))
	must(tr.ReadBehind(ctx, "j", 1))
	must(tr.ReadBehind(ctx, "j", 3))
	must(tr.ReadBegan(ctx, "other", at, 4))
	want("two", map[int64]Read{1: {Began: at, Behind: true}, 2: {Began: at}})
	must(tr.ReadBegan(ctx, "j", at.Add(time.Minute), 1))
	want("read again", map[int64]Read{1: {Began: at.Add(time.Minute)}, 2: {Began: at}})
	// They go with the job.
	must(tr.Expire(ctx, "j", time.Minute))
	mr.FastForward(2 * time.Minute)
	want("expired", map[int64]Read{})
	for _, k := range mr.Keys() {
		if k == key("j", "behind") || k == key("j", "reads") {
			t.Errorf("%s kept", k)
		}
	}
}
