package e2e

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
)

// An account deletes many posts at once, new and old ones. Its next check
// reports every one of them unavailable, in the database and to the platform,
// and nothing else changes: text, counts, comments and media stay, and no
// count becomes 0. When the posts are back, so are they here (D-168).
func TestManyPostsDisappear(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 41, Pages: 1, PostsPerPage: 24, PostSpacing: 14 * time.Hour, MaxComments: 6},
		Config: func(c *config.Config) { c.Contract.Enabled = true }})
	ctx := context.Background()
	key := s.Key(t, api.ScopeJobsWrite, api.ScopeDataRead)
	page := s.Fake.World.Pages()[0]
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	posts := slices.Clone(page.Posts)
	slices.SortFunc(posts, func(a, b *fakefb.Post) int { return b.CreatedAt.Compare(a.CreatedAt) })
	for _, p := range posts {
		if len(p.Comments) == 0 {
			if err := s.Fake.World.AddComments(p.ID, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	s.runJob(t, key, page.Vanity, "full")

	// held is everything stored about the posts but their status.
	held := func() map[string]string {
		t.Helper()
		out := map[string]string{}
		for name, q := range map[string]string{
			"posts":    `SELECT string_agg((to_jsonb(p) - 'status' - 'unavailable_at' - 'last_seen_at' - 'comments_synced_at')::text, '|' ORDER BY post_id) FROM posts p`,
			"comments": `SELECT string_agg(comment_id || status || coalesce(text, '') || coalesce(reaction_count, 0), '|' ORDER BY comment_id) FROM comments`,
			"counts":   `SELECT count(*)::text FROM post_metrics`,
			"media":    `SELECT count(*)::text FROM media`,
		} {
			var v string
			if err := s.DB.QueryRow(ctx, q).Scan(&v); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			out[name] = v
		}
		return out
	}
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ($1, $2, 10800, now())`,
		"v:"+strings.ToLower(page.Vanity), page.ID)
	check := func() {
		t.Helper()
		exec(`UPDATE post_refresh SET next_refresh_at = now() + interval '1 day'`) // only the check tells
		exec(`UPDATE page_schedule SET next_run_at = now() - interval '1 second'`)
		if err := s.Planner.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		var id string
		if err := s.DB.QueryRow(ctx, `SELECT last_job_id::text FROM page_schedule WHERE page_id = $1`, page.ID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "the check", 3*time.Minute, func() bool {
			return count(t, s, `SELECT count(*) FROM jobs WHERE job_id = $1 AND finished_at IS NOT NULL`, id) == 1
		})
	}
	gone := func() (out []int) {
		t.Helper()
		rows, err := s.DB.Query(ctx, `SELECT post_id FROM posts WHERE status = 'unavailable' AND unavailable_at IS NOT NULL`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			out = append(out, slices.IndexFunc(posts, func(p *fakefb.Post) bool { return p.ID == id }))
		}
		slices.Sort(out)
		return out
	}
	// told is the availability the platform was last told, by the post's
	// place, and how many of its events were partial.
	told := func() (map[int]string, int) {
		t.Helper()
		last, at, partial := map[int]string{}, map[int]time.Time{}, 0
		for _, r := range contractRecords(t, s, contract.TopicPost) {
			m := &contentv1.Post{}
			if err := proto.Unmarshal(r.Value, m); err != nil {
				t.Fatal(err)
			}
			i := slices.IndexFunc(posts, func(p *fakefb.Post) bool { return contract.PostID(p.ID) == m.Envelope.Id })
			if m.Envelope.Partial {
				partial++
				if m.Text != nil || m.Counts != nil || m.Status.Since == nil {
					t.Errorf("a status event says more, or not since when: %v", m)
				}
			}
			if !r.Timestamp.Before(at[i]) {
				last[i], at[i] = strings.ToLower(strings.TrimPrefix(m.Status.Availability.String(), "AVAILABILITY_"))+" "+m.Status.Reason, r.Timestamp
			}
		}
		return last, partial
	}

	check()
	if got := gone(); len(got) > 0 {
		t.Fatalf("gone before anything was deleted: %v", got)
	}
	before := held()
	deleted := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 13} // three days back is about 5
	var ids []int64
	for _, i := range deleted {
		ids = append(ids, posts[i].ID)
	}
	restore := s.Fake.World.RemovePosts(ids...)
	check()
	waitFor(t, "the posts to be marked", 30*time.Second, func() bool { return len(gone()) >= len(deleted) })
	if got := gone(); !slices.Equal(got, deleted) {
		t.Errorf("gone %v, want %v", got, deleted)
	}
	for what, was := range before {
		if got := held()[what]; got != was {
			t.Errorf("the %s changed:\n%s\n%s", what, was, got)
		}
	}
	want := map[int]string{}
	for i := range posts {
		want[i] = "visible "
	}
	for _, i := range deleted {
		want[i] = "unavailable node_null"
	}
	waitFor(t, "the platform to be told", 30*time.Second, func() bool { got, _ := told(); return maps.Equal(got, want) })
	if _, partial := told(); partial != len(deleted) {
		t.Errorf("%d status events for %d posts", partial, len(deleted))
	}

	restore()
	check()
	waitFor(t, "the posts to be back", 30*time.Second, func() bool { return len(gone()) == 0 })
	for i := range want {
		want[i] = "visible "
	}
	waitFor(t, "the platform to be told", 30*time.Second, func() bool { got, _ := told(); return maps.Equal(got, want) })
	if _, partial := told(); partial != len(deleted) {
		t.Errorf("a post that is back goes out whole: %d status events", partial)
	}
	if n := count(t, s, `SELECT count(*) FROM post_index WHERE missing_since IS NOT NULL OR gone_at IS NOT NULL`); n != 0 {
		t.Errorf("%d posts still noted", n)
	}
}
