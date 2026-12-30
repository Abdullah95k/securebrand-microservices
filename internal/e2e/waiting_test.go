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

// While a post's comments wait for their turn, neither the page's next runs
// nor its refresh queue them again: they are read once, with everything that
// was asked for meanwhile, and the runs that left the post to the one that
// waits end without it.
func TestWaitingPostIsQueuedOnce(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 41, Pages: 1, PostsPerPage: 8, PostSpacing: 18 * time.Hour,
		MaxComments: 40, ReplyProbability: 0.3, MaxReplies: 6},
		Config: func(c *config.Config) {
			c.Crawler.NewPosts.Enabled = true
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
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ($1, $2, 10800, now())`, "v:"+page.Vanity, page.ID)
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
	read := func(id string) {
		t.Helper()
		waitFor(t, "the run reads the timeline", time.Minute, func() bool { return job(id).Counters["timelines_finished"] == 1 })
	}
	admin := kadm.NewClient(s.Producer.Client())
	queued := func() (n int64) {
		t.Helper()
		ends, err := admin.ListEndOffsets(ctx, s.Producer.Topic("fbs.task.post.new"), s.Producer.Topic("fbs.task.post.p1"))
		if err != nil {
			t.Fatal(err)
		}
		ends.Each(func(o kadm.ListedOffset) { n += o.Offset })
		return n
	}
	joined := func(by string) float64 {
		t.Helper()
		var m dto.Metric
		if err := metrics.PostsJoined.WithLabelValues(by).Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	checks0, refreshes0 := joined("check"), joined("refresh")

	all := s.copts.Stages
	s.copts.Stages = []string{"page", "retry"} // nobody reads comments
	s.RestartCrawler(t)
	first := run()
	read(first)
	var grown, old *fakefb.Post // the newest, and one only its refresh asks for
	with := int64(0)
	for _, p := range page.Posts {
		if len(p.Comments) > 0 {
			with++
			if grown == nil || p.CreatedAt.After(grown.CreatedAt) {
				grown = p
			}
			if !p.Pinned && time.Since(p.CreatedAt) > 73*time.Hour {
				old = p
			}
		}
	}
	if with < 3 || old == nil || queued() != with {
		t.Fatalf("%d posts have comments and %d tasks wait", with, queued())
	}

	// More comments on a post that waits, and a new post.
	if err := s.Fake.World.AddComments(grown.ID, 7); err != nil {
		t.Fatal(err)
	}
	fresh, err := s.Fake.World.AddPost(page.ID, "posted while the others wait", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Fake.World.AddComments(fresh.ID, 5); err != nil {
		t.Fatal(err)
	}
	second := run()
	read(second)
	if n := queued(); n != with+1 {
		t.Errorf("%d comments tasks wait, want %d and the new post's", n, with)
	}
	// The next run finds every post waiting, a due refresh too: it asks
	// for nothing and ends.
	waitFor(t, "the post is stored", time.Minute, func() (ok bool) {
		if err := s.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM posts WHERE post_id = $1)`, old.ID).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	})
	exec(`INSERT INTO post_refresh (post_id, page_id, post_created_at, next_refresh_at)
		SELECT post_id, page_id, post_created_at, now() - interval '1 second' FROM posts WHERE post_id = $1`, old.ID)
	third := run()
	if j := s.waitJob(t, key, third, time.Minute); j.Status != "completed" || j.Counters["comments"] != 0 {
		t.Errorf("a run that left every post to the ones that wait: %+v", j)
	}
	if n := queued(); n != with+1 {
		t.Errorf("%d comments tasks wait, want still %d", n, with+1)
	}
	if n := joined("check") - checks0; n < 2 {
		t.Errorf("%v posts left by the runs, want what the second and third found", n)
	}
	if n := joined("refresh") - refreshes0; n != 1 {
		t.Errorf("%v refreshes joined a task that waits, want 1", n)
	}

	s.copts.Stages = all
	s.RestartCrawler(t)
	j1, j2 := s.waitJob(t, key, first, 2*time.Minute), s.waitJob(t, key, second, 2*time.Minute)
	if j1.Status != "completed" || j2.Status != "completed" {
		t.Fatalf("jobs %+v and %+v", j1, j2)
	}
	if n := j1.Counters["posts_already_read"] + j2.Counters["posts_already_read"]; n != 0 {
		t.Errorf("%d tasks found their post read already, want none", n)
	}
	if n := queued(); n != with+1 {
		t.Errorf("%d comments tasks in all, want one a post (%d)", n, with+1)
	}
	truth, _ := s.Fake.World.TruthFor(page.ID, time.Time{})
	for _, p := range truth.Posts {
		if got := s.comments(t, p.PostID); got != p.TotalComments {
			t.Errorf("a post from %s: %d comments stored, want %d", p.CreatedAt.Format(time.DateTime), got, p.TotalComments)
		}
	}
	// Read, the post is asked for again as before.
	if err := s.Fake.World.AddComments(grown.ID, 2); err != nil {
		t.Fatal(err)
	}
	if j := s.waitJob(t, key, run(), 2*time.Minute); j.Status != "completed" || j.Counters["comments"] < 2 {
		t.Errorf("the run after they were read: %+v", j)
	}
	truth, _ = s.Fake.World.TruthFor(page.ID, time.Time{})
	for _, p := range truth.Posts {
		if got := s.comments(t, p.PostID); p.PostID == grown.ID && got != p.TotalComments {
			t.Errorf("%d comments stored after its last run, want %d", got, p.TotalComments)
		}
	}
}

// A post whose comments take many turns to read is read once, though its
// page is run again and again meanwhile and its refresh comes due: the runs
// leave it to the reading under way and end without waiting for it. When that
// reading breaks off, the next run reads the post.
func TestBigPostIsReadOnce(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 43, Pages: 1, PostsPerPage: 3, PostSpacing: 30 * time.Hour, MaxComments: 3},
		Faults: fakefb.Faults{Latency: 100 * time.Millisecond},
		Config: func(c *config.Config) {
			c.Crawler.NewPosts.Enabled = true
			c.Crawler.YieldPages, c.Crawler.CommentsPageSize = 1, 10
			c.Scheduler.OverlapRuns = true
			c.Scheduler.FirstRunWindow = 0
		}})
	ctx := context.Background()
	key := s.Key(t, api.ScopeAdmin)
	page := s.Fake.World.Pages()[0]
	big := page.Posts[0]
	for _, p := range page.Posts {
		if p.CreatedAt.After(big.CreatedAt) {
			big = p
		}
	}
	if err := s.Fake.World.AddComments(big.ID, 1200); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ($1, $2, 10800, now())`, "v:"+page.Vanity, page.ID)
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
	reader := func() (string, uint32) {
		t.Helper()
		r, ok, err := s.tracker.ReadingUnderWay(ctx, big.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return "", 0
		}
		return r.Job, r.Seq
	}
	begins := func(id string) {
		t.Helper()
		waitFor(t, "its reading is under way", time.Minute, func() bool { j, seq := reader(); return j == id && seq >= 2 })
	}

	// A reading that breaks off: its job is cancelled.
	broken := run()
	begins(broken)
	if err := s.tracker.Cancel(ctx, broken); err != nil {
		t.Fatal(err)
	}
	first := run()
	begins(first)
	others := 0
	for ; others < 3; others++ {
		id := run()
		if j := s.waitJob(t, key, id, time.Minute); j.Status != "completed" || j.Counters["comment_pages"] > 4 {
			t.Errorf("a run while the post is read: %+v", j)
		}
		if by, _ := reader(); by != first {
			break // it has ended
		}
	}
	if others < 2 {
		t.Fatalf("the post was read before two more runs of its page had ended: the test shows nothing")
	}
	j := s.waitJob(t, key, first, 2*time.Minute)
	if j.Status != "completed" || j.Counters["comments"] < 1200 {
		t.Errorf("the run that read it: %+v", j)
	}
	truth, _ := s.Fake.World.TruthFor(page.ID, time.Time{})
	for _, p := range truth.Posts {
		if got := s.comments(t, p.PostID); got != p.TotalComments {
			t.Errorf("a post from %s: %d comments stored, want %d", p.CreatedAt.Format(time.DateTime), got, p.TotalComments)
		}
	}
	// It has ended, so what comes next is read as before.
	if err := s.Fake.World.AddComments(big.ID, 4); err != nil {
		t.Fatal(err)
	}
	if j := job(s.waitJob(t, key, run(), time.Minute).ID); j.Counters["comments"] < 4 {
		t.Errorf("the run after it: %+v", j)
	}
}
