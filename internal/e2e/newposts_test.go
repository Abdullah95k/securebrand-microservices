package e2e

import (
	"context"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// A backlog doesn't hold up new posts: the page is looked at again though
// the comments its last run asked for still wait, a new post's comments wait
// in their own topic, read before the rest, and a post two runs asked for is
// read once.
func TestNewPostsBeforeTheBacklog(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 31, Pages: 1, PostsPerPage: 8, PostSpacing: 18 * time.Hour,
		MaxComments: 40, ReplyProbability: 0.3, MaxReplies: 6},
		Config: func(c *config.Config) {
			c.Crawler.NewPosts.Enabled = true
			c.Scheduler.FirstRunWindow = 0    // one job a run
			c.Crawler.JoinQueuedPosts = false // as what waited before that was built
		}})
	ctx := context.Background()
	key := s.Key(t, api.ScopeAdmin)
	page := s.Fake.World.Pages()[0]
	if _, err := s.DB.Exec(ctx, `INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ($1, $2, 10800, now())`,
		"v:"+page.Vanity, page.ID); err != nil {
		t.Fatal(err)
	}
	// Nobody reads comments: a backlog.
	all := s.copts.Stages
	s.copts.Stages = []string{"page", "retry"}
	s.RestartCrawler(t)

	run := func() string {
		t.Helper()
		if _, err := s.DB.Exec(ctx, `UPDATE page_schedule SET next_run_at = now() - interval '1 second' WHERE page_id = $1`, page.ID); err != nil {
			t.Fatal(err)
		}
		if err := s.Planner.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := s.DB.QueryRow(ctx, `SELECT last_job_id::text FROM page_schedule WHERE page_id = $1`, page.ID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	job := func(id string) jobView {
		return decodeBody[jobView](t, s.Do(t, key, "GET", "/v1/jobs/"+id, nil), 200)
	}
	admin := kadm.NewClient(s.Producer.Client())
	waiting := func(lane string) (n int64) {
		t.Helper()
		ends, err := admin.ListEndOffsets(ctx, s.Producer.Topic("fbs.task.post."+lane))
		if err != nil {
			t.Fatal(err)
		}
		ends.Each(func(o kadm.ListedOffset) { n += o.Offset })
		return n
	}
	young, older := int64(0), int64(0)
	for _, p := range page.Posts {
		switch {
		case len(p.Comments) == 0:
		case time.Since(p.CreatedAt) < s.Cfg.Crawler.NewPosts.MaxAge:
			young++
		default:
			older++
		}
	}
	if young == 0 || older == 0 {
		t.Fatalf("the test needs new and older posts: %d and %d", young, older)
	}

	first := run()
	waitFor(t, "the first run reads the timeline", time.Minute, func() bool { return job(first).Counters["timelines_finished"] == 1 })
	if n, p := waiting("new"), waiting("p1"); n != young || p != older {
		t.Fatalf("%d tasks wait as new posts' and %d as others', want %d and %d", n, p, young, older)
	}
	if id := run(); id != first {
		t.Fatal("a second run started before the first had ended, with overlap_runs off")
	}
	s.Cfg.Scheduler.OverlapRuns = true
	fresh, err := s.Fake.World.AddPost(page.ID, "posted while the backlog waits", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Fake.World.AddComments(fresh.ID, 5); err != nil {
		t.Fatal(err)
	}
	second := run()
	if second == first {
		t.Fatal("the page's next run waited for the comments of its last one")
	}
	waitFor(t, "the second run reads the timeline", time.Minute, func() bool { return job(second).Counters["timelines_finished"] == 1 })
	again := waiting("new") + waiting("p1") - young - older - 1
	if again < 1 || waiting("new") != 2*young+1 {
		t.Fatalf("%d new posts' tasks, %d queued again", waiting("new"), again)
	}

	// A read counts for tasks queued a moment before it (clocks differ).
	time.Sleep(3 * time.Second)
	s.copts.Stages = all
	s.RestartCrawler(t)
	j1, j2 := s.waitJob(t, key, first, 2*time.Minute), s.waitJob(t, key, second, 2*time.Minute)
	if j1.Status != "completed" || j2.Status != "completed" {
		t.Fatalf("jobs %+v and %+v", j1, j2)
	}
	if got := j1.Counters["posts_already_read"] + j2.Counters["posts_already_read"]; got != again {
		t.Errorf("%d tasks found their post read, want the %d queued twice", got, again)
	}
	truth, _ := s.Fake.World.TruthFor(page.ID, time.Time{})
	for _, p := range truth.Posts {
		if got := s.comments(t, p.PostID); got != p.TotalComments {
			t.Errorf("a post from %s: %d comments stored, want %d", p.CreatedAt.Format(time.DateTime), got, p.TotalComments)
		}
	}
	replies := int64(0)
	ends, err := admin.ListEndOffsets(ctx, s.Producer.Topic("fbs.task.thread.new"))
	if err != nil {
		t.Fatal(err)
	}
	ends.Each(func(o kadm.ListedOffset) { replies += o.Offset })
	if replies == 0 {
		t.Error("no replies of the new posts were queued before the others'")
	}
	t.Logf("new %d, older %d, queued again %d, reply tasks of new posts %d", young, older, again, replies)
}

// A hot page's comments wait before everyone else's whatever the post's age,
// its refreshes and the replies too. Its check is answered once the timeline
// is read, and a post is counted once its own comments are, though the job
// still runs. A check walled off from the start is neither.
func TestHotPageGoesFirst(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 37, Pages: 1, PostsPerPage: 8, PostSpacing: 18 * time.Hour,
		MaxComments: 40, ReplyProbability: 0.3, MaxReplies: 6},
		Config: func(c *config.Config) {
			c.Crawler.NewPosts.Enabled = true
			c.Crawler.NewPosts.HotTimelines = true
			c.Scheduler.HotPages.Enabled = true
			c.Scheduler.OverlapRuns = true
			c.Scheduler.FirstRunWindow = 0 // one job a run
		}})
	ctx := context.Background()
	key := s.Key(t, api.ScopeAdmin)
	page := s.Fake.World.Pages()[0]
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, hot_since, created_at)
		VALUES ($1, $2, 10800, now(), now() - interval '2 days', now() - interval '9 days')`, "v:"+page.Vanity, page.ID)
	run := func() string {
		t.Helper()
		exec(`UPDATE page_schedule SET next_run_at = now() - interval '1 second' WHERE page_id = $1`, page.ID)
		if err := s.Planner.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := s.DB.QueryRow(ctx, `SELECT last_job_id::text FROM page_schedule WHERE page_id = $1`, page.ID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	job := func(id string) jobView {
		return decodeBody[jobView](t, s.Do(t, key, "GET", "/v1/jobs/"+id, nil), 200)
	}
	late := func(when string, want float64) {
		t.Helper()
		if err := s.Planner.TierGauges(ctx); err != nil {
			t.Fatal(err)
		}
		var m dto.Metric
		if err := metrics.HotPagesLate.Write(&m); err != nil {
			t.Fatal(err)
		}
		if got := m.GetGauge().GetValue(); got != want {
			t.Errorf("%s: %v hot pages late, want %v", when, got, want)
		}
	}
	// hoursOn is two hours without a check: the last one is late by then.
	hoursOn := func() {
		t.Helper()
		exec(`UPDATE crawl_cursors SET last_full_at = last_full_at - interval '2 hours', last_incremental_at = last_incremental_at - interval '2 hours'`)
		exec(`UPDATE jobs SET finished_at = finished_at - interval '2 hours'`)
		late("two hours on", 1)
	}
	admin := kadm.NewClient(s.Producer.Client())
	queued := func(topic string) (n int64) {
		t.Helper()
		ends, err := admin.ListEndOffsets(ctx, s.Producer.Topic("fbs.task."+topic))
		if err != nil {
			t.Fatal(err)
		}
		ends.Each(func(o kadm.ListedOffset) { n += o.Offset })
		return n
	}
	stages := func(names ...string) {
		t.Helper()
		s.copts.Stages = names
		s.RestartCrawler(t)
	}

	if j := s.waitJob(t, key, run(), 2*time.Minute); j.Status != "completed" {
		t.Fatalf("the first check: %+v", j)
	}
	late("checked", 0)
	if first, rest := queued("page.new"), queued("page.p1"); first == 0 || rest != 0 {
		t.Errorf("%d tasks for the timeline waited before the other pages' and %d with them, want all before", first, rest)
	}
	hoursOn()

	// Over a day old and read at every check, and one only its refresh reads.
	var grown, old *fakefb.Post
	for _, p := range page.Posts {
		switch age := time.Since(p.CreatedAt); {
		case p.Pinned || len(p.Comments) == 0:
		case age > 25*time.Hour && age < 47*time.Hour:
			grown = p
		case age > 73*time.Hour && old == nil:
			old = p
		}
	}
	if grown == nil || old == nil {
		t.Fatal("no posts for the test")
	}
	if err := s.Fake.World.AddComments(grown.ID, 3); err != nil {
		t.Fatal(err)
	}
	if err := s.Fake.World.AddReplies(grown.Comments[len(grown.Comments)-1].ID, 2); err != nil {
		t.Fatal(err)
	}
	if err := s.Fake.World.AddComments(old.ID, 2); err != nil {
		t.Fatal(err)
	}
	refresh := func() {
		t.Helper()
		exec(`UPDATE post_refresh SET next_refresh_at = now() + interval '1 day'`)
		exec(`UPDATE post_refresh SET next_refresh_at = now() - interval '1 second' WHERE post_id = $1`, old.ID)
	}
	refresh()
	var before time.Time
	if err := s.DB.QueryRow(ctx, `SELECT now()`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	stages("page", "retry") // nobody reads comments
	new0, p1, threads0, threadsP1 := queued("post.new"), queued("post.p1"), queued("thread.new"), queued("thread.p1")
	second := run()
	if n := queued("post.new"); n != new0+1 {
		t.Errorf("%d refreshes wait before the others, want 1", n-new0)
	}
	waitFor(t, "the second check reads the timeline", time.Minute, func() bool { return job(second).Counters["timelines_finished"] == 1 })
	if n := queued("post.new"); n != new0+2 || queued("post.p1") != p1 {
		t.Errorf("%d comments tasks wait before the others and %d with them, want 2 and none", n-new0, queued("post.p1")-p1)
	}
	late("comments still wait", 0)

	// What is stored of a post, once it was read since the check began.
	type figures struct {
		State        string
		Top, Replies int64
	}
	read := func(p *fakefb.Post) (f figures, ok bool) {
		t.Helper()
		if err := s.DB.QueryRow(ctx, `SELECT comments_state, comments_collected, replies_collected, comments_synced_at > $2 FROM posts WHERE post_id = $1`,
			p.ID, before).Scan(&f.State, &f.Top, &f.Replies, &ok); err != nil {
			t.Fatal(err)
		}
		return f, ok
	}
	stored := func(p *fakefb.Post) (f figures) {
		t.Helper()
		if err := s.DB.QueryRow(ctx, `SELECT count(*) FILTER (WHERE depth = 0), count(*) FILTER (WHERE depth > 0) FROM comments WHERE post_id = $1`,
			p.ID).Scan(&f.Top, &f.Replies); err != nil {
			t.Fatal(err)
		}
		return f
	}
	if _, ok := read(grown); ok {
		t.Fatal("a post counts as read while its comments wait")
	}
	stages("page", "post", "retry") // nobody reads replies
	waitFor(t, "the posts are counted", time.Minute, func() bool {
		_, g := read(grown)
		_, o := read(old)
		return g && o
	})
	if j := job(second); j.Status != "running" {
		t.Fatalf("the job doesn't wait for the replies: %+v", j)
	}
	if n := queued("thread.new"); n == threads0 || queued("thread.p1") != threadsP1 {
		t.Errorf("%d replies tasks wait before the others and %d with them, want all before", n-threads0, queued("thread.p1")-threadsP1)
	}
	want := stored(grown)
	want.State = "partial"
	if got, _ := read(grown); got != want || int(got.Top+got.Replies) != s.comments(t, grown.ID) {
		t.Errorf("a post whose replies wait: %+v, want %+v", got, want)
	}
	want = stored(old)
	want.State = "complete"
	if got, _ := read(old); got != want {
		t.Errorf("a post read whole: %+v, want %+v", got, want)
	}
	stages("page", "post", "thread", "retry")
	if j := s.waitJob(t, key, second, time.Minute); j.Status != "completed" {
		t.Fatalf("the second check: %+v", j)
	}
	truth, _ := s.Fake.World.TruthFor(page.ID, time.Time{})
	for _, p := range truth.Posts {
		if got := s.comments(t, p.PostID); (p.PostID == grown.ID || p.PostID == old.ID) && got != p.TotalComments {
			t.Errorf("%d comments stored, want %d", got, p.TotalComments)
		}
	}
	want = stored(grown)
	want.State = "complete"
	if got, _ := read(grown); got != want {
		t.Errorf("a post whose job ended: %+v, want %+v", got, want)
	}

	// Facebook's wall from the first request on: no answer, and no reading.
	hoursOn()
	refresh()
	s.stop("finalizer") // it would take the readings
	s.Fake.SetFaults(fakefb.Faults{LoginWall: true})
	third := run()
	waitFor(t, "the walled check ends", 2*time.Minute, func() bool {
		st, err := s.tracker.Status(ctx, third)
		return err == nil && st.Spawned == 2 && st.Pending == 0
	})
	if c := job(third).Counters; c["timelines_truncated"] != 1 || c["posts_truncated"] != 1 || c["pages_fetched"] != 0 {
		t.Fatalf("the walled check: %v", c)
	}
	if r, err := s.tracker.PostsRead(ctx, 10); err != nil || len(r) != 0 {
		t.Errorf("a walled post counts as read: %v %v", r, err)
	}
	late("walled", 1)
	s.RestartFinalizer()
	if j := s.waitJob(t, key, third, time.Minute); j.Status != "partial" {
		t.Errorf("the walled check: %+v", j)
	}
	late("walled, and its job ended", 1)
}
