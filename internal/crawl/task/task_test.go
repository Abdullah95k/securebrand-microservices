package task

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

func TestNormalizeRef(t *testing.T) {
	cases := map[string]string{
		"https://www.facebook.com/Nike":                    "v:nike",
		"https://m.facebook.com/nike/posts/123":            "v:nike",
		"facebook.com/profile.php?id=100064&sk=about":      "id:100064",
		"https://www.facebook.com/pages/Some-Name/1234567": "id:1234567",
		"100064000000000":                                  "id:100064000000000",
		"brand.official":                                   "v:brand.official",
		"v:already":                                        "v:already",
		"v:Already.Brand":                                  "v:already.brand",
		"id:42":                                            "id:42",
		"id:007":                                           "id:7",
		"0042":                                             "id:42",
	}
	for in, want := range cases {
		got, err := NormalizeRef(in)
		if err != nil || got != want {
			t.Errorf("NormalizeRef(%q) = %q, %v; want %q", in, got, err, want)
		}
		// A stored reference normalizes to itself, so it can be used again.
		if again, err := NormalizeRef(got); err != nil || again != got {
			t.Errorf("NormalizeRef(%q) = %q, %v; not idempotent", got, again, err)
		}
	}
	// A canonical reference becomes a URL path: one that would leave
	// Facebook (//host/...) or isn't an id or vanity is refused.
	for _, bad := range []string{"", "https://www.facebook.com/", "nike page!",
		"v:/attacker.example/x", "v://attacker.example", "v:", "v:..", "..", "https://www.facebook.com/../x", "id:abc", "id:-5", "-5", "0", "id:0", "profile.php?id=-3", "facebook.com/pages/x/0", "id:12/../x", "V:nike"} {
		if _, err := NormalizeRef(bad); err == nil {
			t.Errorf("NormalizeRef(%q) should fail", bad)
		}
	}
}

func TestDeterministicIDs(t *testing.T) {
	a := NewPage("job1", taskv1.Lane_LANE_P0, fbv1.CrawlMode_CRAWL_MODE_FULL, "v:nike", 0, "", &taskv1.Limits{})
	b := NewPage("job1", taskv1.Lane_LANE_P0, fbv1.CrawlMode_CRAWL_MODE_FULL, "v:nike", 0, "", &taskv1.Limits{})
	if a.TaskId != b.TaskId || a.LineageId != b.LineageId {
		t.Fatal("same inputs must give the same ids")
	}
	c := Continuation(a, "cur")
	if c.TaskId == a.TaskId || c.LineageId != a.LineageId || c.Seq != 1 {
		t.Fatalf("continuation ids wrong: %+v", c)
	}
	if Continuation(a, "cur").TaskId != c.TaskId {
		t.Fatal("continuations must be deterministic")
	}
	r := Retry(a, "")
	if r.TaskId != a.TaskId || r.Attempt != 1 {
		t.Fatal("retry keeps the task id")
	}
}

// Retries keep counting attempts (they pick the proxy tier) and carry the
// stall count the worker maintains; a continuation starts both again.
func TestRetryAndContinuationCounters(t *testing.T) {
	tk := &taskv1.Task{TaskId: "t", Cursor: "c1", Attempt: 2, Stalls: 1}
	if r := Retry(tk, "c2"); r.Attempt != 3 || r.Stalls != 1 || r.Cursor != "c2" {
		t.Fatalf("retry: %+v", r)
	}
	if r := Retry(tk, ""); r.Cursor != "c1" {
		t.Fatalf("retry without cursor moved it: %q", r.Cursor)
	}
	if c := Continuation(tk, "c9"); c.Attempt != 0 || c.Stalls != 0 || c.Seq != tk.Seq+1 {
		t.Fatalf("continuation: %+v", c)
	}
}

func TestRefID(t *testing.T) {
	for ref, want := range map[string]int64{"id:100067000000001": 100067000000001, "v:news.iraq": 0, "id:": 0, "id:x1": 0, "id:-5": 0, "100067000000001": 0} {
		if got := RefID(ref); got != want {
			t.Errorf("RefID(%q) = %d, want %d", ref, got, want)
		}
	}
}

// A retried search or check keeps its scope (and so its task id); a check
// queued again later is another task.
func TestRetryKeepsSearchAndCheckScopes(t *testing.T) {
	at := time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC)
	for _, orig := range []*taskv1.Task{
		NewSearch(7, "erbil", "en", at.Add(-time.Hour), at),
		NewCheck("v:some.page", 42, at),
	} {
		r := Retry(orig, "")
		if r.TaskId != orig.TaskId || ScopeKey(r) != ScopeKey(orig) || r.Scope == nil {
			t.Fatalf("retry of %v lost its scope: %v", orig.Kind, r)
		}
	}
	if a, b := NewCheck("v:some.page", 42, at), NewCheck("v:some.page", 42, at.Add(time.Microsecond)); a.TaskId == b.TaskId {
		t.Fatal("two queueings of a check share a task id")
	}
}

// New posts' comments and replies wait in topics of their own only on the
// scheduled lane, while the post is young and crawler.new_posts is on; a hot
// page's do whatever the post's age.
func TestTopicOfNewPosts(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	on := config.NewPosts{Enabled: true, MaxAge: 24 * time.Hour}
	off, emptied := config.NewPosts{MaxAge: 24 * time.Hour}, config.NewPosts{Enabled: true}
	build := func(lane taskv1.Lane, age time.Duration, hot bool) (post, thread, page *taskv1.Task) {
		page = NewPage("j", lane, fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, "v:x", 1, "", nil)
		page.Hot = hot
		at := timestamppb.New(now.Add(-age))
		post = NewPost(page, fbv1.CrawlMode_CRAWL_MODE_FULL, &taskv1.PostScope{PostId: 2, PageId: 1, PostCreatedAt: at})
		thread = NewThread(post, fbv1.CrawlMode_CRAWL_MODE_FULL, &taskv1.ThreadScope{PostId: 2, PageId: 1, CommentId: 3, PostCreatedAt: at})
		return post, thread, page
	}
	for name, c := range map[string]struct {
		lane         taskv1.Lane
		age          time.Duration
		hot          bool
		cfg          config.NewPosts
		post, thread string
	}{
		"new":                {taskv1.Lane_LANE_P1, 23 * time.Hour, false, on, "fbs.task.post.new", "fbs.task.thread.new"},
		"a day old":          {taskv1.Lane_LANE_P1, 24 * time.Hour, false, on, "fbs.task.post.p1", "fbs.task.thread.p1"},
		"on demand":          {taskv1.Lane_LANE_P0, time.Hour, false, on, "fbs.task.post.p0", "fbs.task.thread.p0"},
		"backfill":           {taskv1.Lane_LANE_P2, time.Hour, false, on, "fbs.task.post.p2", "fbs.task.thread.p2"},
		"off":                {taskv1.Lane_LANE_P1, time.Hour, false, off, "fbs.task.post.p1", "fbs.task.thread.p1"},
		"being emptied":      {taskv1.Lane_LANE_P1, time.Hour, false, emptied, "fbs.task.post.p1", "fbs.task.thread.p1"},
		"hot":                {taskv1.Lane_LANE_P1, 30 * 24 * time.Hour, true, on, "fbs.task.post.new", "fbs.task.thread.new"},
		"hot, on demand":     {taskv1.Lane_LANE_P0, 30 * 24 * time.Hour, true, on, "fbs.task.post.p0", "fbs.task.thread.p0"},
		"hot, backfill":      {taskv1.Lane_LANE_P2, time.Hour, true, on, "fbs.task.post.p2", "fbs.task.thread.p2"},
		"hot, off":           {taskv1.Lane_LANE_P1, time.Hour, true, off, "fbs.task.post.p1", "fbs.task.thread.p1"},
		"hot, being emptied": {taskv1.Lane_LANE_P1, time.Hour, true, emptied, "fbs.task.post.p1", "fbs.task.thread.p1"},
	} {
		post, thread, page := build(c.lane, c.age, c.hot)
		for what, x := range map[string][2]*taskv1.Task{"queued": {post, thread}, "queued again": {Retry(post, ""), Retry(thread, "")},
			"going on": {Continuation(post, "c"), Continuation(thread, "c")}} {
			if p, th := Topic(x[0], c.cfg, now), Topic(x[1], c.cfg, now); p != c.post || th != c.thread {
				t.Errorf("%s, %s: %s and %s, want %s and %s", name, what, p, th, c.post, c.thread)
			}
		}
		if got := Topic(page, c.cfg, now); got != "fbs.task.page."+topics.LaneName(c.lane) {
			t.Errorf("%s: the page task waits in %s", name, got)
		}
	}
	// A hot page's timeline does with hot_timelines, but not the scan for its
	// older posts' counts.
	timelines := on
	timelines.HotTimelines = true
	for name, c := range map[string]struct {
		lane   taskv1.Lane
		hot    bool
		counts []int64
		cfg    config.NewPosts
		want   string
	}{
		"hot":           {taskv1.Lane_LANE_P1, true, nil, timelines, "new"},
		"another page":  {taskv1.Lane_LANE_P1, false, nil, timelines, "p1"},
		"on demand":     {taskv1.Lane_LANE_P0, true, nil, timelines, "p0"},
		"backfill":      {taskv1.Lane_LANE_P2, true, nil, timelines, "p2"},
		"older counts":  {taskv1.Lane_LANE_P1, true, []int64{5}, timelines, "p1"},
		"new posts off": {taskv1.Lane_LANE_P1, true, nil, config.NewPosts{MaxAge: time.Hour, HotTimelines: true}, "p1"},
	} {
		_, _, page := build(c.lane, 0, c.hot)
		page.GetPage().CountsOf = c.counts
		for what, x := range map[string]*taskv1.Task{"queued": page, "queued again": Retry(page, ""), "going on": Continuation(page, "c")} {
			if got := Topic(x, c.cfg, now); got != "fbs.task.page."+c.want {
				t.Errorf("%s, %s: the timeline waits in %s, want %s", name, what, got, c.want)
			}
		}
	}
	// So does asking whether missing posts are gone, but for a backfill.
	_, _, page := build(taskv1.Lane_LANE_P1, 0, false)
	missing := NewMissing(page, 7, 0)
	if got := Topic(missing, on, now); got != "fbs.task.post.new" || missing.JobId != page.JobId || missing.Lane != page.Lane {
		t.Errorf("missing posts are asked for in %s: %v", got, missing)
	}
	_, _, page = build(taskv1.Lane_LANE_P2, 0, false)
	if got := Topic(NewMissing(page, 7, 0), on, now); got != "fbs.task.post.p2" {
		t.Errorf("a backfill's missing posts are asked for in %s", got)
	}
	if NewMissing(page, 7, 0).TaskId == NewMissing(page, 7, 5).TaskId || NewMissing(page, 7, 0).TaskId == NewMissing(page, 8, 0).TaskId {
		t.Error("two missing tasks share an id")
	}
	// A post whose time isn't known is not new, but a hot page's goes first.
	for _, hot := range []bool{false, true} {
		post, _, _ := build(taskv1.Lane_LANE_P1, 0, hot)
		post.GetPost().PostCreatedAt = nil
		if GoesFirst(post, on, now) != hot {
			t.Errorf("a post without a time goes first: %v (hot: %v)", !hot, hot)
		}
	}
}

// A retry remembers when its task was first queued; the next segment of a
// stream is queued anew.
func TestRetryKeepsWhenItWasQueued(t *testing.T) {
	page := NewPage("j", taskv1.Lane_LANE_P1, fbv1.CrawlMode_CRAWL_MODE_FULL, "v:x", 1, "", nil)
	page.EnqueuedAt = timestamppb.New(time.Now().Add(-time.Hour))
	if r := Retry(Retry(page, ""), "c"); !r.EnqueuedAt.AsTime().Equal(page.EnqueuedAt.AsTime()) {
		t.Errorf("queued at %v, want %v", r.EnqueuedAt.AsTime(), page.EnqueuedAt.AsTime())
	}
	if c := Continuation(page, "c"); time.Since(c.EnqueuedAt.AsTime()) > time.Minute {
		t.Errorf("the next segment was queued at %v", c.EnqueuedAt.AsTime())
	}
}
