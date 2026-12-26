package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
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
			c.Scheduler.FirstRunWindow = 0 // one job a run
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
