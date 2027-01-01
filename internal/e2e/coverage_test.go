package e2e

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
)

// postCoverage returns the coverage sent of each post so far, in order.
func postCoverage(t *testing.T, s *Stack) map[string][]*contentv1.Post {
	t.Helper()
	out := map[string][]*contentv1.Post{}
	for _, r := range contractRecords(t, s, contract.TopicPost) {
		p := &contentv1.Post{}
		if err := proto.Unmarshal(r.Value, p); err != nil {
			t.Fatal(err)
		}
		if p.Coverage == nil {
			continue
		}
		if err := contract.Check(contract.Event{Msg: p}, true); err != nil || string(r.Key) != p.Envelope.Id || !p.Envelope.Partial || p.Text != nil {
			t.Fatalf("a post's coverage: %v %v", err, p)
		}
		out[p.Envelope.Id] = append(out[p.Envelope.Id], p)
	}
	return out
}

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

	// Two of the posts a refresh reads below, their oldest comments pushed
	// past the first page of a newest-first read.
	var old []*fakefb.Post
	for _, p := range page.Posts {
		if time.Since(p.CreatedAt) > 9*24*time.Hour && len(p.Comments) > 0 && len(old) < 2 {
			old = append(old, p)
		}
	}
	if len(old) < 2 {
		t.Fatal("no posts for the test")
	}
	for _, p := range old {
		if err := s.Fake.World.AddComments(p.ID, 30); err != nil {
			t.Fatal(err)
		}
	}

	began := time.Now()
	full := run("")
	c := record(full.ID)
	if c.Kind != coveragev1.JobKind_JOB_KIND_ON_DEMAND || c.Status != coveragev1.JobStatus_JOB_STATUS_COMPLETED || len(c.Reasons) != 0 ||
		!c.WindowFrom.AsTime().Equal(oldest) || !c.WindowTo.AsTime().Equal(newest) {
		t.Errorf("a full read: %v\nwant a window from %s to %s", c, oldest, newest)
	}
	if c.Completeness.Posts == 0 || c.Completeness.PostsTruncated != 0 || c.Completeness.GetMedianRatio() == 0 || c.Counters["comments"] == 0 {
		t.Errorf("a full read's completeness: %v", c)
	}

	// And one for each post it read, with when the reading began.
	type stored struct{ reported, top, replies int64 }
	posted := map[string]stored{}
	rows, err := s.DB.Query(ctx, `SELECT post_id, coalesce(comment_count_total, 0), comments_collected, replies_collected FROM posts WHERE page_id = $1`, page.ID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		var p stored
		if err := rows.Scan(&id, &p.reported, &p.top, &p.replies); err != nil {
			t.Fatal(err)
		}
		posted[contract.PostID(id)] = p
	}
	rows.Close()
	of := func(sent map[string][]*contentv1.Post, job string) map[string]*contentv1.Post {
		out := map[string]*contentv1.Post{}
		for id, ps := range sent {
			for _, p := range ps {
				if p.Envelope.Provenance.JobIds[0] == job {
					out[id] = p
				}
			}
		}
		return out
	}
	waitFor(t, "the posts' coverage", 30*time.Second, func() bool { return len(of(postCoverage(t, s), full.ID)) == len(posted) })
	some := false
	for id, p := range of(postCoverage(t, s), full.ID) {
		want, c := posted[id], p.Coverage
		at := c.SyncedAt.GetAt().AsTime()
		if c.CommentsState != contentv1.CommentsState_COMMENTS_STATE_COMPLETE || c.Reason != "" || c.GetCommentsReported() != want.reported ||
			c.GetCommentsCollected() != want.top || c.GetRepliesCollected() != want.replies || at.Before(began) || at.After(time.Now()) {
			t.Errorf("%s: %v, want %+v", id, p, want)
		}
		some = some || want.top > 0
	}
	if !some {
		t.Error("no post with comments")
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

	atCap := map[string]*contentv1.Post{}
	waitFor(t, "the posts' coverage at the cap", 30*time.Second, func() bool {
		atCap = of(postCoverage(t, s), capped.ID)
		n := 0
		for _, p := range atCap {
			if p.Coverage.CommentsState == contentv1.CommentsState_COMMENTS_STATE_PARTIAL && p.Coverage.Reason == "limit" {
				n++
			}
		}
		return int64(n) == c.Completeness.PostsTruncated
	})
	for id, p := range atCap {
		if posted[id].reported == 0 {
			t.Errorf("%s has no comments, and was sent twice in a day: %v", id, p)
		}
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
	scheduled := func() string {
		t.Helper()
		// Days after the last refresh (post_refresh.min_interval). recrawls:
		// none is due to be read whole.
		if _, err := s.DB.Exec(ctx, `UPDATE post_refresh SET next_refresh_at = CASE WHEN post_created_at < now() - interval '9 days'
			THEN now() - interval '1 second' ELSE now() + interval '1 day' END,
			last_refresh_at = last_refresh_at - interval '4 days', recrawls = 99`); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB.Exec(ctx, `UPDATE page_schedule SET next_run_at = now() - interval '1 second'`); err != nil {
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
		return id
	}
	id := scheduled()
	c = record(id)
	from := c.WindowFrom.AsTime()
	if c.Kind != coveragev1.JobKind_JOB_KIND_SCHEDULED || c.Status != coveragev1.JobStatus_JOB_STATUS_COMPLETED ||
		from.After(time.Now().Add(-72*time.Hour)) || from.Before(time.Now().Add(-7*24*time.Hour)) || !c.WindowTo.AsTime().Equal(newest) {
		t.Errorf("a scheduled job: %v", c)
	}
	if c.Completeness.Posts == 0 {
		t.Errorf("the job refreshed no older post: %v", c)
	}

	// A refresh reads the newest comments only: what the cap left out above
	// is still missing, until the post is read whole.
	refreshed := func(job string, want map[string]contentv1.CommentsState) {
		t.Helper()
		got := map[string]contentv1.CommentsState{}
		waitFor(t, "the refreshed posts' coverage", 30*time.Second, func() bool {
			sent := of(postCoverage(t, s), job)
			for id := range want {
				if sent[id] == nil {
					return false
				}
				got[id] = sent[id].Coverage.CommentsState
			}
			return true
		})
		if !maps.Equal(got, want) {
			t.Errorf("refreshed posts: %v, want %v", got, want)
		}
	}
	const complete, partial = contentv1.CommentsState_COMMENTS_STATE_COMPLETE, contentv1.CommentsState_COMMENTS_STATE_PARTIAL
	answered, quiet := contract.PostID(old[0].ID), contract.PostID(old[1].ID)
	refreshed(id, map[string]contentv1.CommentsState{answered: partial, quiet: partial})

	// Read whole, then someone answers an old comment on one: its refresh
	// can't see the answer, but Facebook's count tells of it.
	record(run("").ID)
	first := old[0].Comments[0]
	for _, c := range old[0].Comments {
		if c.CreatedAt.Before(first.CreatedAt) {
			first = c
		}
	}
	// Older than the newest comment: a newer one would count as found.
	if err := s.Fake.World.AddRepliesAt(first.ID, 1, first.CreatedAt); err != nil {
		t.Fatal(err)
	}
	refreshed(scheduled(), map[string]contentv1.CommentsState{answered: partial, quiet: complete})
}
