package e2e

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
)

// Each page job that ends sends a record of what it did and how far back it
// looked (contract.coverage): the whole timeline for a full read, back past
// the refresh horizon for a scheduled one, whatever older posts it also
// refreshed, and only as far as a cap let it.
func TestCoverageRecords(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 23, Pages: 1, PostsPerPage: 24, PostSpacing: 12 * time.Hour, MaxComments: 60},
		Config: func(c *config.Config) { c.Contract.Enabled, c.Contract.Coverage = true, true }})
	ctx := context.Background()
	key := s.Key(t, api.ScopeJobsWrite, api.ScopeDataRead)
	page := s.Fake.World.Pages()[0]
	cl, err := kgo.NewClient(kgo.SeedBrokers(s.Cfg.Kafka.Brokers...), kgo.ConsumeTopics(s.Cfg.Kafka.TopicPrefix+contract.TopicCoverage),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	records := map[string]*coveragev1.JobCoverage{}
	record := func(job string) *coveragev1.JobCoverage {
		t.Helper()
		pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for records[job] == nil && pctx.Err() == nil {
			cl.PollFetches(pctx).EachRecord(func(r *kgo.Record) {
				c := &coveragev1.JobCoverage{}
				if err := proto.Unmarshal(r.Value, c); err != nil {
					t.Fatal(err)
				}
				records[c.JobId] = c
			})
		}
		c := records[job]
		if c == nil {
			t.Fatal("no record of the job")
		}
		if want := fmt.Sprintf("fb:account:%d", page.ID); c.SubjectId != want || c.FinishedAt == nil || c.Counters["posts"] == 0 || c.Counters["bytes"] == 0 {
			t.Errorf("record %v, subject %s", c, want)
		}
		return c
	}
	var posts []time.Time // the timeline's, newest first
	newest := time.Time{}
	for _, p := range page.Posts {
		if !p.Pinned {
			posts = append(posts, p.CreatedAt.Truncate(time.Second))
		}
		if p.CreatedAt.After(newest) {
			newest = p.CreatedAt.Truncate(time.Second)
		}
	}
	slices.SortFunc(posts, func(a, b time.Time) int { return b.Compare(a) })
	oldest := posts[len(posts)-1]
	run := func(options string) jobView {
		t.Helper()
		j := decodeBody[jobView](t, s.Do(t, key, "POST", "/v1/jobs", []byte(fmt.Sprintf(`{"page":%q,"mode":"full"%s}`, page.Vanity, options))), http.StatusAccepted)
		return s.waitJob(t, key, j.ID, 3*time.Minute)
	}

	full := run("")
	c := record(full.ID)
	if c.Kind != coveragev1.JobKind_JOB_KIND_ON_DEMAND || c.Status != coveragev1.JobStatus_JOB_STATUS_COMPLETED || len(c.Reasons) != 0 ||
		!c.WindowFrom.AsTime().Equal(oldest) || !c.WindowTo.AsTime().Equal(newest) {
		t.Errorf("a full read: %v\nwant a window from %s to %s", c, oldest, newest)
	}
	if c.Completeness.Posts == 0 || c.Completeness.PostsTruncated != 0 || c.Completeness.GetMedianRatio() == 0 || c.Counters["comments"] == 0 {
		t.Errorf("a full read's completeness: %v", c)
	}

	// Stopped by the comment cap: the job is still complete, its record isn't.
	capped := run(`,"max_comments_per_post":1`)
	c = record(capped.ID)
	if capped.Status != "completed" || c.Status != coveragev1.JobStatus_JOB_STATUS_PARTIAL || len(c.Reasons) != 1 || c.Reasons[0].Class != "limit" ||
		c.Completeness.PostsTruncated == 0 || c.Reasons[0].Count != c.Completeness.PostsTruncated || !c.WindowFrom.AsTime().Equal(oldest) {
		t.Errorf("at the comment cap: job %s, record %v", capped.Status, c)
	}
	if n := count(t, s, `SELECT count(*) FROM posts WHERE page_id = $1 AND comments_state NOT IN ('complete')`, page.ID); n != 0 {
		t.Errorf("%d posts changed state at the comment cap", n)
	}

	// Stopped by the post cap: no older post counts as looked at.
	few := run(`,"max_posts":8`)
	c = record(few.ID)
	if c.Status != coveragev1.JobStatus_JOB_STATUS_PARTIAL || len(c.Reasons) != 1 || c.Reasons[0].Class != "limit" ||
		c.WindowFrom.AsTime().Before(posts[8]) || !c.WindowTo.AsTime().Equal(newest) {
		t.Errorf("at the post cap: %v, want a window from %s on", c, posts[8])
	}

	// A scheduled job looks back past its horizon, and the refresh of the
	// oldest post it carries doesn't stretch that.
	if _, err := s.DB.Exec(ctx, `INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ($1, $2, 10800, now() - interval '1 second')`,
		"v:"+page.Vanity, page.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.Adaptive.AfterJob(ctx, page.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(ctx, `UPDATE post_refresh SET next_refresh_at = CASE WHEN post_created_at < now() - interval '9 days'
		THEN now() - interval '1 second' ELSE now() + interval '1 day' END`); err != nil {
		t.Fatal(err)
	}
	if err := s.Planner.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := s.DB.QueryRow(ctx, `SELECT last_job_id::text FROM page_schedule WHERE page_id = $1`, page.ID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the scheduled job", 3*time.Minute, func() bool {
		return count(t, s, `SELECT count(*) FROM jobs WHERE job_id = $1 AND finished_at IS NOT NULL`, id) == 1
	})
	c = record(id)
	from := c.WindowFrom.AsTime()
	if c.Kind != coveragev1.JobKind_JOB_KIND_SCHEDULED || c.Status != coveragev1.JobStatus_JOB_STATUS_COMPLETED ||
		from.After(time.Now().Add(-72*time.Hour)) || from.Before(time.Now().Add(-7*24*time.Hour)) || !c.WindowTo.AsTime().Equal(newest) {
		t.Errorf("a scheduled job: %v", c)
	}
	if c.Completeness.Posts == 0 {
		t.Errorf("the job refreshed no older post: %v", c)
	}
}
