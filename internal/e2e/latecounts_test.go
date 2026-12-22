package e2e

import (
	"context"
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// A hot page's posts get their counts read once more at 7 and at 30 days
// (scheduler.hot_pages.late_counts), and nothing else changes: no other older
// post is read, no comment, and neither the job nor its coverage record tells.
func TestLateCounts(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 31, Pages: 1, PostsPerPage: 42, PostSpacing: 19 * time.Hour, MaxComments: 12},
		Config: func(c *config.Config) {
			c.Scheduler.HotPages.Enabled, c.Scheduler.HotPages.LateCounts = true, true
			c.Contract.Enabled, c.Contract.Coverage = true, true
		}})
	ctx := context.Background()
	key := s.Key(t, api.ScopeJobsWrite, api.ScopeDataRead)
	page := s.Fake.World.Pages()[0]
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	// A video whose captions were read when it was new.
	video, err := s.Fake.World.AddVideoPost(page.ID, time.Now().Add(-7*24*time.Hour-5*time.Hour), 9_000_004)
	if err != nil {
		t.Fatal(err)
	}
	s.runJob(t, key, page.Vanity, "full")
	exec(`UPDATE posts SET last_seen_at = post_created_at + interval '3 days' WHERE post_created_at < now() - interval '3 days'`)
	exec(`UPDATE posts SET captions_state = 'fetched', captions = '[{"locale":"ar_AR","text":"kept","source":"auto"}]' WHERE post_id = $1`, video.ID)

	day := 24 * time.Hour
	due := map[int64]bool{}
	var other *fakefb.Post // about two weeks old: not asked for
	for _, p := range page.Posts {
		switch age := time.Since(p.CreatedAt); {
		case age >= 7*day && age < 9*day, age >= 30*day && age < 32*day:
			due[p.ID] = true
		case age > 14*day && age < 16*day:
			other = p
		}
	}
	if len(due) < 5 || !due[video.ID] || other == nil {
		t.Fatalf("no posts for the test: %d due", len(due))
	}
	shares := func() map[int64]int64 {
		t.Helper()
		rows, err := s.DB.Query(ctx, `SELECT post_id, coalesce(share_count, 0) FROM posts WHERE post_created_at < now() - interval '4 days'`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[int64]int64{}
		for rows.Next() {
			var id, n int64
			if err := rows.Scan(&id, &n); err != nil {
				t.Fatal(err)
			}
			out[id] = n
		}
		return out
	}
	counted := func() map[string]int {
		t.Helper()
		out := map[string]int{}
		for _, r := range contractRecords(t, s, contract.TopicMetrics) {
			m := &contentv1.Metrics{}
			if err := proto.Unmarshal(r.Value, m); err != nil {
				t.Fatal(err)
			}
			if m.TargetKind == "post" {
				out[m.Envelope.Id]++
			}
		}
		return out
	}
	// One that is no longer on the page is looked for and missed.
	exec(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, content_hash, first_seen_at, last_seen_at)
		VALUES (now() - interval '8 days', 999999, $1, 'status', '\x01', now() - interval '8 days', now() - interval '5 days')`, page.ID)
	outcome := func(o string) float64 { return testutil.ToFloat64(metrics.LateCounts.WithLabelValues(o)) }
	hadRead, hadMissed := outcome("read"), outcome("missed")
	hadShares, hadCounts, hadComments := shares(), counted(), count(t, s, `SELECT count(*) FROM comments WHERE post_created_at < now() - interval '4 days'`)
	if err := s.Fake.World.AddShares(page.ID, 1000); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{other.ID, video.ID} {
		if err := s.Fake.World.AddComments(id, 3); err != nil {
			t.Fatal(err)
		}
	}

	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, hot_since) VALUES ($1, $2, 10800, now(), now())`,
		"v:"+strings.ToLower(page.Vanity), page.ID)
	check := func() (id string) {
		t.Helper()
		exec(`UPDATE post_refresh SET next_refresh_at = now() + interval '1 day'`) // out of the way
		exec(`UPDATE page_schedule SET next_run_at = now() - interval '1 second', late_counts_at = NULL`)
		if err := s.Planner.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if err := s.DB.QueryRow(ctx, `SELECT last_job_id::text FROM page_schedule WHERE page_id = $1`, page.ID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the check", 3*time.Minute, func() bool {
			return count(t, s, `SELECT count(*) FROM jobs WHERE job_id = $1 AND finished_at IS NOT NULL`, id) == 1
		})
		return id
	}
	id := check()
	if r, m := outcome("read")-hadRead, outcome("missed")-hadMissed; int(r) != len(due) || m != 1 {
		t.Errorf("read %v and missed %v, want %d and 1", r, m, len(due))
	}

	want := maps.Clone(hadShares)
	for p := range due {
		want[p] += 1000
	}
	if got := shares(); !maps.Equal(got, want) {
		for p, n := range got {
			if n != want[p] {
				t.Errorf("post %d (due: %v): %d shares, want %d", p, due[p], n, want[p])
			}
		}
	}
	if n := count(t, s, `SELECT count(*) FROM comments WHERE post_created_at < now() - interval '4 days'`); n != hadComments {
		t.Errorf("comments of older posts: %d, were %d", n, hadComments)
	}
	now := counted()
	for p := range want {
		cid, n := contract.PostID(p), 0
		if due[p] {
			n = 1
		}
		if now[cid]-hadCounts[cid] != n {
			t.Errorf("post %d (due: %v): %d new content.metrics.v1 records, want %d", p, due[p], now[cid]-hadCounts[cid], n)
		}
	}
	kept := false // only a reading after the captions were stored has them
	for _, r := range contractRecords(t, s, contract.TopicPost) {
		p := &contentv1.Post{}
		if err := proto.Unmarshal(r.Value, p); err != nil {
			t.Fatal(err)
		}
		kept = kept || p.Envelope.Id == contract.PostID(video.ID) && len(p.Captions) == 1 && p.Captions[0].Text == "kept"
	}
	if !kept {
		t.Error("the video lost its captions when its counts were read")
	}

	// What the API and the coverage record tell of the job.
	resp := s.Do(t, s.Key(t, api.ScopeAdmin), "GET", "/v1/jobs/"+id, nil)
	j := decodeBody[map[string]any](t, resp, 200)
	b, _ := json.Marshal(j)
	for _, word := range []string{"late", "hot", "counts_of"} {
		if strings.Contains(strings.ToLower(string(b)), word) {
			t.Errorf("the job tells %q: %s", word, b)
		}
	}
	if j["status"] != "completed" {
		t.Errorf("the check: %s", b)
	}
	found := false
	for _, r := range contractRecords(t, s, contract.TopicCoverage) {
		c := &coveragev1.JobCoverage{}
		if err := proto.Unmarshal(r.Value, c); err != nil {
			t.Fatal(err)
		}
		if c.JobId == id {
			found = true
			if from := c.WindowFrom.AsTime(); from.Before(time.Now().Add(-7*day)) || c.Status != coveragev1.JobStatus_JOB_STATUS_COMPLETED {
				t.Errorf("coverage: %v", c)
			}
		}
	}
	if !found {
		t.Error("no coverage record")
	}

	// With only the 7-day ones due the scan stops below them: the page has
	// three times as many posts.
	exec(`UPDATE posts SET last_seen_at = post_created_at + interval '3 days' WHERE post_created_at < now() - interval '7 days'
		AND post_created_at > now() - interval '9 days'`)
	hadRead = outcome("read")
	requests := count(t, s, `SELECT (counters->>'requests')::int FROM jobs WHERE job_id = $1`, check())
	if r := outcome("read") - hadRead; r < 2 || requests > 13 {
		t.Errorf("counts of %v posts in %d requests", r, requests)
	}
}
