package persist

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func partitioned(t *testing.T) (*pgxpool.Pool, context.Context) {
	t.Helper()
	db := testenv.Postgres(t)
	ctx := context.Background()
	if _, err := store.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	return db, ctx
}

// table prints a query's rows, for comparing what is stored.
func table(t *testing.T, db *pgxpool.Pool, q string, args ...any) string {
	t.Helper()
	rows, err := db.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	for rows.Next() {
		vs, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&b, vs...)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// Facebook gives a post another creation_time in a later read: the post and
// its comments stay under the first one, in the database and in what is sent
// on, whichever month, whichever comes first, post or comment.
func TestAPostHasOneTime(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	first := now.Add(-3 * time.Hour)
	for i, second := range []time.Time{first.Add(20 * time.Second), first.Add(-5 * time.Hour), first.AddDate(0, -1, 0), first.AddDate(-1, 0, 0)} {
		post := int64(501 + i)
		var live contract.Batch
		w := &Writer{DB: db, Collect: &live}
		read := func(at, created time.Time, text string) {
			t.Helper()
			if err := w.Posts(ctx, []*fbv1.Post{{Obs: obs(at, text), PostId: post, PageId: 9, CreatedAt: timestamppb.New(created), Text: text}}); err != nil {
				t.Fatal(err)
			}
			if err := w.Comments(ctx, []*fbv1.Comment{
				{Obs: obs(at, text), CommentId: post * 10, PostId: post, PageId: 9, PostCreatedAt: timestamppb.New(created), Text: "a comment"},
				{Obs: obs(at, text), CommentId: post*10 + at.Unix()%7 + 1, PostId: post, PageId: 9, PostCreatedAt: timestamppb.New(created), Text: "new in " + text},
			}); err != nil {
				t.Fatal(err)
			}
		}
		base := now.Add(-time.Hour).Truncate(7 * time.Second)
		read(base, first, "one")
		read(base.Add(time.Second), second, "two")
		read(base.Add(2*time.Second), first, "three")
		if got, want := table(t, db, `SELECT post_created_at = $2, text, first_seen_at = $3, last_seen_at = $4 FROM posts WHERE post_id = $1`,
			post, first, base, base.Add(2*time.Second)), "true three true true\n"; got != want {
			t.Errorf("second time %v: posts:\n%swant %s", second, got, want)
		}
		if got, want := table(t, db, `SELECT count(*), count(DISTINCT comment_id), bool_and(post_created_at = $2) FROM comments WHERE post_id = $1`, post, first), "4 4 true\n"; got != want {
			t.Errorf("second time %v: comments: %swant %s", second, got, want)
		}
		// What is sent on has the one time too: a post whose time comes and
		// goes is otherwise sent again with every read.
		for _, p := range live.Posts {
			if !p.CreatedAt.AsTime().Equal(first) {
				t.Errorf("sent on with %v, want %v", p.CreatedAt.AsTime(), first)
			}
		}
		if len(live.Posts) != 3 || len(live.Comments) != 6 {
			t.Errorf("sent on: %d posts, %d comments", len(live.Posts), len(live.Comments))
		}
		// A deletion found by a read with the other time.
		if err := w.Comments(ctx, []*fbv1.Comment{{Obs: obs(now, "d"), CommentId: post * 10, PostId: post, PageId: 9,
			PostCreatedAt: timestamppb.New(second), Status: fbv1.CommentStatus_COMMENT_STATUS_DELETED}}); err != nil {
			t.Fatal(err)
		}
		if got := table(t, db, `SELECT status FROM comments WHERE comment_id = $1`, post*10); got != "deleted\n" {
			t.Errorf("second time %v: the deleted comment is %s", second, got)
		}
	}
	if got, want := table(t, db, `SELECT count(*), count(*) FILTER (WHERE post_created_at = $1) FROM post_index`, first), "4 4\n"; got != want {
		t.Errorf("post_index: %swant %s", got, want)
	}
}

// Comments can be stored before their post: the post then takes their time.
func TestCommentsBeforeTheirPost(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	w := &Writer{DB: db}
	c := &fbv1.Comment{Obs: obs(now, "c"), CommentId: 1, PostId: 601, PageId: 9, PostCreatedAt: timestamppb.New(now.Add(-time.Hour)), Text: "early"}
	if err := w.Comments(ctx, []*fbv1.Comment{c}); err != nil {
		t.Fatal(err)
	}
	if err := w.Posts(ctx, []*fbv1.Post{{Obs: obs(now, "p"), PostId: 601, PageId: 9, CreatedAt: timestamppb.New(now.Add(-2 * time.Hour)), Text: "late مرحبا العراق"}}); err != nil {
		t.Fatal(err)
	}
	if got, want := table(t, db, `SELECT p.post_created_at = $1, i.post_created_at = $1, c.post_created_at = $1, i.page_id, i.relevance > 0
		FROM posts p JOIN post_index i USING (post_id) JOIN comments c USING (post_id)`, now.Add(-time.Hour)), "true true true 9 true\n"; got != want {
		t.Errorf("got %swant %s", got, want)
	}
	// Nothing is registered for a deletion, or for a page that is not stored.
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key) VALUES ('page', '8')`); err != nil {
		t.Fatal(err)
	}
	at := timestamppb.New(now)
	if err := w.Comments(ctx, []*fbv1.Comment{
		{Obs: obs(now, "c"), CommentId: 2, PostId: 602, PageId: 9, PostCreatedAt: at, Status: fbv1.CommentStatus_COMMENT_STATUS_DELETED},
		{Obs: obs(now, "c"), CommentId: 3, PostId: 603, PageId: 8, PostCreatedAt: at, Text: "of an erased page"},
		{Obs: obs(now, "c"), CommentId: 4, PostId: 604, PageId: 9, Text: "without its post's time"},
		{Obs: obs(now, "c"), CommentId: 5, PostId: 601, PageId: 9, Text: "without it, of a stored post"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Posts(ctx, []*fbv1.Post{{Obs: obs(now, "p"), PostId: 605, PageId: 8, CreatedAt: at}}); err != nil {
		t.Fatal(err)
	}
	if got := table(t, db, `SELECT post_id FROM post_index ORDER BY 1`); got != "601\n" {
		t.Errorf("registered:\n%s", got)
	}
	if got := table(t, db, `SELECT comment_id FROM comments ORDER BY 1`); got != "1\n" {
		t.Errorf("comments stored:\n%s", got)
	}
}

// Two writers that register the same new posts in opposite orders wait for
// each other in turn, not both at once.
func TestClaimsDontLockEachOtherOut(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	const posts = 4000
	for round := range 4 {
		var ps [2][]store.PostTime
		for i := range posts {
			id := int64(round*posts + i + 1)
			for w := range ps {
				ps[w] = append(ps[w], store.PostTime{PostID: id, PageID: 9, Created: now.Add(time.Duration(w) * time.Minute)})
			}
		}
		slices.Reverse(ps[1])
		var got [2]map[int64]time.Time
		var wg sync.WaitGroup
		for w := range ps {
			wg.Go(func() {
				if err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) (err error) {
					got[w], err = store.ClaimPostTimes(ctx, tx, ps[w])
					return err
				}); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if len(got[0]) != posts || !maps.EqualFunc(got[0], got[1], time.Time.Equal) {
			t.Fatalf("round %d: the writers got %d and %d times, not the same", round, len(got[0]), len(got[1]))
		}
	}
}

// Writers that store the same new posts at once, each with another time and
// in another order, agree on one, and none waits for another for ever.
func TestWritersAgreeOnAPostsTime(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	const posts, writers = 40, 6
	var wg sync.WaitGroup
	errs := make(chan error, 2*writers)
	for n := range writers {
		at := timestamppb.New(now.Add(-time.Duration(n+1) * time.Minute))
		var ps []*fbv1.Post
		var cs []*fbv1.Comment
		for i := range posts {
			id := int64(700 + (i*7+n*11)%posts)
			ps = append(ps, &fbv1.Post{Obs: obs(now, "p"), PostId: id, PageId: 9, CreatedAt: at})
			cs = append(cs, &fbv1.Comment{Obs: obs(now, "c"), CommentId: id*10 + int64(n), PostId: id, PageId: 9, PostCreatedAt: at, Text: "x"})
		}
		wg.Go(func() { errs <- (&Writer{DB: db}).Posts(ctx, ps) })
		wg.Go(func() { errs <- (&Writer{DB: db}).Comments(ctx, cs) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	if got, want := table(t, db, `SELECT (SELECT count(*) FROM posts), (SELECT count(*) FROM comments),
		(SELECT count(*) FROM posts p JOIN post_index i USING (post_id, post_created_at)), (SELECT count(*) FROM comments c JOIN post_index i USING (post_id, post_created_at))`),
		fmt.Sprintln(posts, posts*writers, posts, posts*writers); got != want {
		t.Errorf("posts, comments, and those under their post's time: %swant %s", got, want)
	}
}

// A post filed under its page's number and read again under its own ID,
// which is already stored with another time: what was under the page's
// number moves to that time.
func TestRefilingAPostStoredWithAnotherTime(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	const page = int64(100064000000888)
	own, read := now.Add(-time.Hour), now.Add(-3*time.Hour)
	var live contract.Batch
	w := &Writer{DB: db, Collect: &live}
	p := func(created time.Time, refiled bool) *fbv1.Post {
		return &fbv1.Post{Obs: obs(now, "p"), PostId: 611, PageId: page, CreatedAt: timestamppb.New(created), RefiledFromPage: refiled}
	}
	if err := w.Posts(ctx, []*fbv1.Post{p(own, false)}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO posts (post_created_at, post_id, page_id, post_type, content_hash, first_seen_at, last_seen_at) VALUES ($1, $2, $2, 'status', '\x01', $1, $1)`,
		`INSERT INTO post_index (post_created_at, post_id, page_id) VALUES ($1, $2, $2)`,
		`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, content_hash, first_seen_at, last_seen_at) VALUES ($1, $2, 71, $2, 0, '\x01', now(), now())`,
	} {
		if _, err := db.Exec(ctx, q, read, page); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Posts(ctx, []*fbv1.Post{p(read, true)}); err != nil {
		t.Fatal(err)
	}
	if got, want := table(t, db, `SELECT p.post_id, p.post_created_at = $1, p.first_seen_at = $2, c.post_id, c.post_created_at = $1, (SELECT count(*) FROM post_index) FROM posts p, comments c`, own, read),
		"611 true true 611 true 1\n"; got != want {
		t.Errorf("got %swant %s", got, want)
	}
	if len(live.Refiled) != 1 || !live.Refiled[0].Moved || len(live.Refiled[0].Comments) != 1 || !live.Refiled[0].CreatedAt.Equal(own) {
		t.Errorf("refiled: %+v", live.Refiled)
	}
}

// The repair of what was stored before: counted first, then every row under
// its post's one time, one row an item, and nothing else touched.
func TestRepairToOneTime(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	h := func(n int) time.Time { return now.Add(time.Duration(n) * time.Hour) }
	right, other, third := h(-50), h(-49), now.AddDate(0, -1, 0)
	long := now.AddDate(-1, 0, 0) // its month's partition was dropped
	// One clock: the database's now() is later than the test's by what the
	// test took so far, which rounds to another hour.
	clock := "'" + now.Format(time.RFC3339) + "'::timestamptz"
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, strings.ReplaceAll(q, "now()", clock), args...); err != nil {
			t.Fatal(err)
		}
	}
	post := func(id, page int64, at, first, last time.Time, set string) {
		t.Helper()
		exec(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, content_hash, first_seen_at, last_seen_at) VALUES ($1, $2, $3, 'status', 'read ' || extract(epoch FROM $5 - now())::int / 3600, '\x01', $4, $5)`, at, id, page, first, last)
		if set != "" {
			exec(`UPDATE posts SET `+set+` WHERE post_id = $1 AND post_created_at = $2`, id, at)
		}
	}
	comment := func(id, post int64, at, first, last time.Time, set string) {
		t.Helper()
		exec(`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, text, content_hash, first_seen_at, last_seen_at) VALUES ($1, $2, $3, 9, 0, 'same', '\x01', $4, $5)`, at, post, id, first, last)
		if set != "" {
			exec(`UPDATE comments SET `+set+` WHERE comment_id = $1 AND post_created_at = $2`, id, at)
		}
	}
	index := func(id, page int64, at time.Time) {
		t.Helper()
		exec(`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES ($1, $2, $3)`, id, page, at)
	}
	// 1: three rows, the newest under a wrong time. Captions and the last
	// coverage are in others.
	index(1, 9, right)
	post(1, 9, right, h(-40), h(-30), `captions = '[{"text":"kept"}]', captions_state = 'fetched'`)
	post(1, 9, other, h(-35), h(-10), `comment_count_total = 8, comments_state = 'partial', comments_synced_at = now() - interval '30 hours'`)
	post(1, 9, third, h(-45), h(-20), `comments_state = 'complete', comments_synced_at = now() - interval '20 hours'`)
	comment(10, 1, right, h(-40), h(-30), "")
	comment(11, 1, other, h(-35), h(-10), "") // only here
	comment(12, 1, third, h(-45), h(-20), "depth = 1")
	// 2: the right row is the newest; each comment is in both.
	index(2, 9, right)
	post(2, 9, right, h(-40), h(-5), "")
	post(2, 9, other, h(-41), h(-20), "")
	comment(20, 2, right, h(-40), h(-5), "text = 'as edited later', edit_count = 2, edited_at = now() - interval '6 hours'")
	comment(20, 2, other, h(-41), h(-20), "edit_count = 1, edited_at = now() - interval '21 hours'")
	comment(21, 2, right, h(-40), h(-20), "")
	comment(21, 2, other, h(-39), h(-5), "text = 'other words'") // an edit neither row saw
	comment(22, 2, right, h(-40), h(-20), "status = 'deleted', deleted_at = now() - interval '15 hours'")
	comment(22, 2, other, h(-40), h(-5), "") // read after the deletion: there
	comment(23, 2, right, h(-40), h(-20), "status = 'deleted', deleted_at = now() - interval '2 hours'")
	comment(23, 2, other, h(-40), h(-5), "") // deleted since
	comment(24, 2, right, h(-40), h(-20), "redacted = true, text = NULL")
	comment(24, 2, other, h(-40), h(-5), "author_id = 'a real person'")
	comment(25, 2, right, h(-40), h(-20), "author_id = 'fb:account:erased:x'")
	comment(25, 2, other, h(-40), h(-5), "author_id = 'a real person'")
	exec(`INSERT INTO post_refresh (post_id, page_id, post_created_at, next_refresh_at) VALUES (2, 9, $1, now()), (5, 9, $2, now())`, other, right)
	// 3: its only row is under a wrong time, and the right month has no partition.
	index(3, 9, long)
	post(3, 9, right, h(-40), h(-30), "")
	comment(30, 3, right, h(-40), h(-30), "")
	// 4: an erased author stays erased, though a later read named them.
	index(4, 9, right)
	post(4, 9, right, h(-40), h(-30), "author_id = 'fb:account:erased:x'")
	post(4, 9, other, h(-35), h(-10), "author_id = 'a real person', author_name = 'Name'")
	// 5 is as it should be.
	index(5, 9, right)
	post(5, 9, right, h(-40), h(-30), "")
	comment(50, 5, right, h(-40), h(-30), "")
	// Two posts of page 77 filed under its number, with a comment each: not one post.
	index(77, 77, right)
	post(77, 77, right, h(-40), h(-30), "")
	post(77, 77, other, h(-40), h(-30), "")
	comment(770, 77, right, h(-40), h(-30), "")
	comment(771, 77, other, h(-40), h(-30), "")
	// 6: a comment of a post fbs never stored.
	comment(60, 6, right, h(-40), h(-30), "")
	exec(`INSERT INTO contract_state (id, content_hash) VALUES ('fb:post:1', '\x01'), ('fb:comment:20', '\x02')`)

	posts := func() string {
		return table(t, db, `SELECT post_id, extract(epoch FROM post_created_at - $1)::int / 3600, text, extract(epoch FROM first_seen_at - $1)::int / 3600, extract(epoch FROM last_seen_at - $1)::int / 3600,
			coalesce(captions->0->>'text', '-'), coalesce(captions_state, '-'), comments_state, coalesce(extract(epoch FROM $1 - comments_synced_at)::int / 3600, -1), coalesce(comments_collected, -1), coalesce(replies_collected, -1),
			coalesce(completeness, -1), coalesce(author_id, '-'), coalesce(author_name, '-') FROM posts ORDER BY post_id, post_created_at`, now)
	}
	comments := func() string {
		return table(t, db, `SELECT comment_id, extract(epoch FROM post_created_at - $1)::int / 3600, coalesce(text, '-'), extract(epoch FROM first_seen_at - $1)::int / 3600, extract(epoch FROM last_seen_at - $1)::int / 3600,
			edit_count, coalesce(extract(epoch FROM edited_at - $1)::int / 3600, 0), status, coalesce(extract(epoch FROM deleted_at - $1)::int / 3600, 0), redacted, coalesce(author_id, '-') FROM comments ORDER BY comment_id, post_created_at`, now)
	}
	rest := func() string {
		return table(t, db, `SELECT post_id, post_created_at FROM post_index ORDER BY 1`) + table(t, db, `SELECT id, content_hash, counts_at FROM contract_state ORDER BY 1`)
	}
	o := OneTime{DB: db}
	before, beforeComments, beforeRest := posts(), comments(), rest()
	got, err := o.Count(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := TimeCounts{Posts: 4, PostRows: 4, PostsAlone: 1, CommentRows: 6, CommentsAlone: 3, Refreshes: 1, AccountPosts: 2, NotInIndex: 1}
	if got != want {
		t.Errorf("counted %+v\nwant    %+v", got, want)
	}
	if posts() != before || comments() != beforeComments || rest() != beforeRest {
		t.Fatal("counting changed something")
	}
	if err := o.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	left, err := o.Count(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := (TimeCounts{AccountPosts: 2, NotInIndex: 1}); left != want || left.Left() || !got.Left() {
		t.Errorf("left %+v, want %+v", left, want)
	}
	year := int(long.Sub(now).Hours())
	if got, want := posts(), fmt.Sprintf(`1 -50 read -10 -45 -10 kept fetched complete 20 2 1 0.375 - -
2 -50 read -5 -41 -5 - - none -1 -1 -1 -1 - -
3 %d read -30 -40 -30 - - none -1 -1 -1 -1 - -
4 -50 read -30 -40 -10 - - none -1 -1 -1 -1 fb:account:erased:x -
5 -50 read -30 -40 -30 - - none -1 -1 -1 -1 - -
77 -50 read -30 -40 -30 - - none -1 -1 -1 -1 - -
77 -49 read -30 -40 -30 - - none -1 -1 -1 -1 - -
`, year); got != want {
		t.Errorf("posts:\n%swant\n%s", got, want)
	}
	if got, want := comments(), fmt.Sprintf(`10 -50 same -40 -30 0 0 visible 0 false -
11 -50 same -35 -10 0 0 visible 0 false -
12 -50 same -45 -20 0 0 visible 0 false -
20 -50 as edited later -41 -5 2 -6 visible 0 false -
21 -50 other words -40 -5 1 -39 visible 0 false -
22 -50 same -40 -5 0 0 visible 0 false -
23 -50 same -40 -5 0 0 deleted -2 false -
24 -50 - -40 -5 0 0 visible 0 true -
25 -50 same -40 -5 0 0 visible 0 false fb:account:erased:x
30 %d same -40 -30 0 0 visible 0 false -
50 -50 same -40 -30 0 0 visible 0 false -
60 -50 same -40 -30 0 0 visible 0 false -
770 -50 same -40 -30 0 0 visible 0 false -
771 -49 same -40 -30 0 0 visible 0 false -
`, year); got != want {
		t.Errorf("comments:\n%swant\n%s", got, want)
	}
	if got := rest(); got != beforeRest {
		t.Errorf("post_index or contract_state changed:\n%swas\n%s", got, beforeRest)
	}
	if got, want := table(t, db, `SELECT post_id, post_created_at = $1 FROM post_refresh ORDER BY 1`, right), "2 true\n5 true\n"; got != want {
		t.Errorf("post_refresh:\n%swant\n%s", got, want)
	}
	// Again: nothing to do.
	after, afterComments := posts(), comments()
	if err := o.Apply(ctx); err != nil || posts() != after || comments() != afterComments {
		t.Errorf("a second run changed something: %v", err)
	}
}

// The persister goes on storing the same posts while they are repaired.
func TestRepairWhileThePersisterWrites(t *testing.T) {
	db, ctx := partitioned(t)
	now := time.Now().UTC().Truncate(time.Second)
	right, other := now.Add(-3*time.Hour), now.Add(-2*time.Hour)
	const posts = 60
	if _, err := db.Exec(ctx, `INSERT INTO post_index (post_id, page_id, post_created_at) SELECT 800 + n, 9, $1 FROM generate_series(1, $2) n`, right, posts); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{right, other} {
		var b pgx.Batch
		// Half of the posts, and of the comments, only under the other time.
		b.Queue(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, content_hash, first_seen_at, last_seen_at)
			SELECT $1, 800 + n, 9, 'status', '\x01', $3, $3 FROM generate_series(1, $2) n WHERE $4 OR n % 2 = 0`, at, posts, right, at.Equal(other))
		b.Queue(`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, content_hash, first_seen_at, last_seen_at)
			SELECT $1, 800 + n, (800 + n) * 10, 9, 0, '\x01', $3, $3 FROM generate_series(1, $2) n WHERE $4 OR n % 2 = 0`, at, posts, right, at.Equal(other))
		if err := db.SendBatch(ctx, &b).Close(); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for n := range 3 {
		wg.Go(func() {
			w := &Writer{DB: db}
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := int64(801 + (i*13+n*20)%posts)
				seen := obs(now.Add(time.Duration(i)*time.Second), fmt.Sprint(n, i))
				if err := w.Posts(ctx, []*fbv1.Post{{Obs: seen, PostId: id, PageId: 9, CreatedAt: timestamppb.New(other)}}); err != nil {
					t.Error(err)
					return
				}
				if err := w.Comments(ctx, []*fbv1.Comment{{Obs: seen, CommentId: id * 10, PostId: id, PageId: 9, PostCreatedAt: timestamppb.New(other), Text: "x"}}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	o := OneTime{DB: db}
	err := o.Apply(ctx)
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if left, err := o.Count(ctx); err != nil || left != (TimeCounts{}) {
		t.Errorf("left %+v, %v", left, err)
	}
	if got, want := table(t, db, `SELECT (SELECT count(*) FROM posts), (SELECT count(*) FROM comments)`), fmt.Sprintln(posts, posts); got != want {
		t.Errorf("posts, comments: %swant %s", got, want)
	}
}
