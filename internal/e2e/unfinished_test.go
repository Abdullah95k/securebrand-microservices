package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
)

// Posts of which only some comments are stored are read to their end by the
// page's next run: those its timeline scan reaches, and the older ones when
// their refresh is due, which would otherwise take only newer comments. After
// that they are refreshed as any other post.
func TestHalfReadPostsAreReadToTheEnd(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 23, Pages: 1, PostsPerPage: 8, PostSpacing: 20 * time.Hour,
		MaxComments: 120, ReplyProbability: 0.1, MaxReplies: 3},
		Config: func(c *config.Config) { c.Scheduler.FirstRunWindow = 0 }}) // one job a run
	ctx := context.Background()
	key := s.Key(t, api.ScopeAdmin)
	page := s.Fake.World.Pages()[0]
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ($1, $2, 10800, now() + interval '1 day')`, "v:"+page.Vanity, page.ID)
	run := func() jobView {
		t.Helper()
		exec(`UPDATE post_refresh SET next_refresh_at = CASE WHEN post_created_at < now() - interval '80 hours'
			THEN now() - interval '1 second' ELSE now() + interval '1 day' END,
			last_refresh_at = last_refresh_at - interval '4 days'`) // past post_refresh.min_interval
		exec(`UPDATE page_schedule SET next_run_at = now() - interval '1 second'`)
		if err := s.Planner.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := s.DB.QueryRow(ctx, `SELECT last_job_id::text FROM page_schedule WHERE page_id = $1`, page.ID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		j := s.waitJob(t, key, id, 2*time.Minute)
		if j.Status != "completed" {
			t.Fatalf("run: %+v", j)
		}
		return j
	}

	// A client's job takes the first page of each post's comments only.
	j := decodeBody[jobView](t, s.Do(t, key, "POST", "/v1/jobs", []byte(fmt.Sprintf(`{"page":%q,"max_comments_per_post":1}`, page.Vanity))), http.StatusAccepted)
	if j = s.waitJob(t, key, j.ID, 2*time.Minute); j.Status != "completed" {
		t.Fatalf("on-demand job: %+v", j)
	}
	ckpt := checkpoint.New(s.Redis)
	var half, older int64
	for _, p := range page.Posts {
		pc, ok := ckpt.GetPost(ctx, p.ID)
		if len(p.Comments) <= 25 { // one page: read to the end
			continue
		}
		if !ok || pc.ReadToEnd() {
			t.Errorf("a post of %d comments read as far as the job's cap counts as read to its end: %+v", len(p.Comments), pc)
		}
		half++
		if time.Since(p.CreatedAt) > 80*time.Hour { // past the timeline scan
			if older++; older == 1 { // nothing is known of the read that was lost
				if err := s.Redis.Del(ctx, fmt.Sprintf("pc:%d", p.ID)).Err(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	truth, _ := s.Fake.World.TruthFor(page.ID, time.Time{})
	want := 0
	for _, p := range truth.Posts {
		want += p.TotalComments
	}
	stored := func() int { return count(t, s, `SELECT count(*) FROM comments WHERE page_id = $1`, page.ID) }
	t.Logf("%d posts half read, %d of them past the timeline scan; %d of %d comments stored", half, older, stored(), want)
	if older < 2 || half == older || stored() >= want {
		t.Fatal("not the posts the test needs")
	}

	first := run()
	if got := stored(); got != want || first.Counters["posts_unfinished"] != older {
		t.Errorf("after a run: %d of %d comments, %d refreshes read whole, want %d", got, want, first.Counters["posts_unfinished"], older)
	}
	second := run()
	t.Logf("comment pages: %d, then %d", first.Counters["comment_pages"], second.Counters["comment_pages"])
	if n := second.Counters["comment_pages"]; second.Counters["posts_unfinished"] != 0 || n < older || n > int64(len(page.Posts)) {
		t.Errorf("the next run read posts whole again, or none: %v", second.Counters)
	}
}
