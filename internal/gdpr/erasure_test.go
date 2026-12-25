package gdpr

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func TestRetryAfter(t *testing.T) {
	for n, want := range map[int]time.Duration{1: time.Minute, 2: 2 * time.Minute, 5: 16 * time.Minute, 9: 4 * time.Hour, 40: 4 * time.Hour} {
		if got := retryAfter(n); got != want {
			t.Errorf("retryAfter(%d) = %v, want %v", n, got, want)
		}
	}
}

// Apply runs requests; record (the default) leaves them alone. The first
// pass needs no Kafka when there is no media to withdraw; the second
// announces the request, so it waits for Kafka like any failing pass: it
// stays pending and is retried once its backoff is over. A request no
// retry can complete fails at once.
func TestErasureRetries(t *testing.T) {
	db := testenv.Postgres(t)
	brokers := testenv.Kafka(t)
	ctx := context.Background()
	prefix := testenv.TopicPrefix()

	down, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}, TopicPrefix: prefix},
		kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	up, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer up.Close()

	author, bogus := uuid.New(), uuid.New()
	for _, q := range []struct {
		id      uuid.UUID
		subject string
	}{{author, "author"}, {bogus, "bogus"}} {
		if _, err := db.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, author_key, input, status)
			VALUES ($1, $2, '\x0102'::bytea, '{}', 'pending')`, q.id, q.subject); err != nil {
			t.Fatal(err)
		}
	}
	state := func(id uuid.UUID) (status string, passes, attempts int, due bool) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT status, passes, attempts, coalesce(next_attempt_at <= now(), true) FROM erasure_requests WHERE id = $1`,
			id).Scan(&status, &passes, &attempts, &due); err != nil {
			t.Fatal(err)
		}
		return
	}
	makeDue := func(id uuid.UUID) {
		t.Helper()
		if _, err := db.Exec(ctx, `UPDATE erasure_requests SET next_attempt_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
	}
	apply := func(p *kafka.Producer) {
		t.Helper()
		if err := (&Eraser{DB: db, Producer: p, Mode: ModeApply}).Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}

	if err := (&Eraser{DB: db, Producer: up}).Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if s, p, n, _ := state(author); s != "pending" || p != 0 || n != 0 {
		t.Fatalf("record mode ran a request: %s, %d passes, %d attempts", s, p, n)
	}

	apply(down)
	if s, p, n, due := state(author); s != "pending" || p != 1 || n != 0 || due {
		t.Fatalf("after the first pass: %s, %d passes, %d attempts, due %v", s, p, n, due)
	}
	if s, _, n, _ := state(bogus); s != "failed" || n != 1 {
		t.Fatalf("an invalid request: %s, %d attempts", s, n)
	}
	makeDue(author)
	apply(down)
	if s, p, n, due := state(author); s != "pending" || p != 1 || n != 1 || due {
		t.Fatalf("after a passing failure: %s, %d passes, %d attempts, due %v", s, p, n, due)
	}

	// Not due yet: nothing happens, even with Kafka back.
	apply(up)
	if s, _, n, _ := state(author); s != "pending" || n != 1 {
		t.Fatalf("retried before its backoff: %s, %d", s, n)
	}
	makeDue(author)
	apply(up)
	if s, p, _, _ := state(author); s != "done" || p != 2 {
		t.Fatalf("after the retry: %s, %d passes", s, p)
	}

	// The last allowed attempt fails the request for good.
	last := uuid.New()
	if _, err := db.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, author_key, input, status, passes, attempts)
		VALUES ($1, 'author', '\x0103'::bytea, '{}', 'pending', 1, $2)`, last, MaxErasureAttempts-1); err != nil {
		t.Fatal(err)
	}
	apply(down)
	if s, _, n, _ := state(last); s != "failed" || n != MaxErasureAttempts {
		t.Fatalf("after the last attempt: %s, %d", s, n)
	}
}

// A writer's Guard waits for an erasure that holds the lock, and then sees
// its suppression entry: it can't check before the erasure commits and
// write after.
func TestGuardWaitsForErasure(t *testing.T) {
	db := testenv.Postgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	erasure, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = erasure.Rollback(ctx) }()
	if err := lockExclusive(ctx, erasure); err != nil {
		t.Fatal(err)
	}
	if _, err := erasure.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key) VALUES ('author', 'abcd'), ('page', '7')`); err != nil {
		t.Fatal(err)
	}

	type result struct {
		author, page bool
		err          error
	}
	got := make(chan result, 1)
	go func() {
		writer, err := db.Begin(ctx)
		if err != nil {
			got <- result{err: err}
			return
		}
		defer func() { _ = writer.Rollback(ctx) }()
		sup, err := Guard(ctx, writer, [][]byte{{0xab, 0xcd}}, []int64{7})
		if err != nil {
			got <- result{err: err}
			return
		}
		got <- result{author: sup.AuthorSuppressed([]byte{0xab, 0xcd}), page: sup.PageSuppressed(7)}
	}()
	select {
	case r := <-got:
		t.Fatalf("the writer did not wait for the erasure: %+v", r)
	case <-time.After(500 * time.Millisecond):
	}
	if err := erasure.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if r := <-got; r.err != nil || !r.author || !r.page {
		t.Fatalf("after the erasure: %+v", r)
	}
}

// recorder is a Republisher that records what it was given; fail makes
// Republish fail, as when Kafka is down.
type recorder struct {
	fail            error
	posts, comments []int64
	accounts        []int64
	refs            [][]string
	during          func() // runs once, while a pass republishes
}

func (r *recorder) Republish(_ context.Context, ch *Changed, _ time.Time) (int, error) {
	if r.fail != nil {
		return 0, r.fail
	}
	if f := r.during; f != nil {
		r.during = nil
		f()
	}
	r.posts, r.comments = append(r.posts, ch.PostIDs...), append(r.comments, ch.CommentIDs...)
	return len(ch.PostIDs) + len(ch.CommentIDs), nil
}

func (r *recorder) Tombstone(_ context.Context, accounts []int64, refs []string) error {
	r.accounts, r.refs = append(r.accounts, accounts...), append(r.refs, refs)
	return nil
}

type query struct {
	sql  string
	args []any
}

func run(t *testing.T, db *pgxpool.Pool, qs ...query) {
	t.Helper()
	for _, q := range qs {
		if _, err := db.Exec(context.Background(), q.sql, q.args...); err != nil {
			t.Fatalf("%s: %v", q.sql, err)
		}
	}
}

// check runs count queries and reports those that differ from want.
func check(t *testing.T, db *pgxpool.Pool, want int, qs ...query) {
	t.Helper()
	for _, q := range qs {
		var n int
		if err := db.QueryRow(context.Background(), q.sql, q.args...).Scan(&n); err != nil || n != want {
			t.Errorf("%s %v = %d (%v), want %d", q.sql, q.args, n, err, want)
		}
	}
}

// pass runs the passes that are due, then makes every pending request due.
func pass(t *testing.T, db *pgxpool.Pool, e *Eraser) {
	t.Helper()
	if err := e.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	run(t, db, query{sql: `UPDATE erasure_requests SET next_attempt_at = now() - interval '1 second' WHERE status = 'pending'`})
}

func replacement(t *testing.T, db *pgxpool.Pool, where string, args ...any) string {
	t.Helper()
	var rep string
	if err := db.QueryRow(context.Background(), `SELECT replacement_id FROM erasure_requests WHERE `+where, args...).Scan(&rep); err != nil {
		t.Fatal(err)
	}
	if !IsReplacement(rep) {
		t.Fatalf("replacement %q", rep)
	}
	return rep
}

// D-098: an erasure deletes the account's personal data and keeps its
// content under its replacement ID. The person (100001): their commenter
// profile and profile picture go; their comment and its photo, the post
// they wrote on another page, their co-authorship and their mentions stay,
// naming the replacement. The page (8): its profile and history, cover,
// schedule and discovery rows go; its posts, their comments, metrics and
// photos stay, under the page's stand-in number. A pass whose republishing
// failed is retried and finds again what it had rewritten.
func TestErasureKeepsContentUnderTheReplacement(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	person := AuthorKey(key, "100001")
	created := time.Now().UTC().Add(-time.Hour)
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(ctx, db, table, created); err != nil {
			t.Fatal(err)
		}
	}
	for _, table := range []string{"post_metrics", "page_snapshots"} {
		if err := store.EnsurePartitionFor(ctx, db, table, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	mention := `[{"offset":0,"length":6,"entity_type":"User","entity_id":"100001","name":"Erased","url":"u"},{"entity_type":"User","entity_id":"100002","name":"Kept"}]`
	run(t, db,
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, text_ranges, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 1, 9, 'status', 'hi Erased', $2, '\x01', now(), now())`, []any{created, mention}},
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, permalink, story_id, extra, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 2, 8, 'status', 'the page speaks', 'https://www.facebook.com/Brand8/posts/2', 's2', '{"k":1}', '\x01', now(), now())`, []any{created}},
		// A post the person co-authored, beside a page and another person,
		// and one they wrote on another page.
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, coauthors, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 3, 7, 'status', '[{"id":"100064000000505","type":"Page"},{"id":"100001","name":"Erased","type":"User"},{"id":"100002","type":"User"}]', '\x01', now(), now())`, []any{created}},
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, author_id, author_name, author_url, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 4, 7, 'status', 'my words', '100001', 'Erased', 'https://www.facebook.com/erased', '\x01', now(), now())`, []any{created}},
		query{`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES (1, 9, $1), (2, 8, $1), (3, 7, $1), (4, 7, $1)`, []any{created}},
		query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, author_id, text, text_ranges, url, extra, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 1, 10, 9, 0, '\xbb', NULL, 'Erased: thanks', $2, NULL, NULL, '\x01', now(), now()),
				($1, 2, 20, 8, 0, '\xbb', NULL, 'on the page', NULL, 'https://www.facebook.com/Brand8/posts/2?comment_id=20', NULL, '\x01', now(), now()),
				($1, 1, 11, 9, 0, $3, '100001', 'the person, in the thread', NULL, NULL, '{"k":1}', '\x01', now(), now())`, []any{created, mention, person}},
		query{`INSERT INTO comment_authors (author_key, author_id, name, profile_url, avatar_url, first_seen_at, last_seen_at)
			VALUES ($1, '100001', 'Erased', 'https://www.facebook.com/erased', 'https://example.com/a.jpg', now(), now())`, []any{person}},
		query{`INSERT INTO post_metrics (post_id, captured_at, page_id) VALUES (1, now(), 9), (2, now(), 8)`, nil},
		query{`INSERT INTO pages (page_id, name, kind, scope) VALUES (100001, 'Erased', 'profile', 'not_monitored')`, nil},
		query{`INSERT INTO pages (page_id, vanity, name) VALUES (8, 'Brand8', 'Brand')`, nil},
		query{`INSERT INTO page_snapshots (page_id, captured_at, name) VALUES (8, now(), 'Brand')`, nil},
		query{`INSERT INTO media (media_id, fb_media_id, variant, kind, owner_type, owner_id, post_id, comment_id, page_id, status, author_key) VALUES
			('00000000-0000-0000-0000-0000000000a1', 'f1', 'orig', 'profile_pic', 'account', 100001, NULL, NULL, NULL, 'discovered', $1),
			('00000000-0000-0000-0000-0000000000a2', 'f2', 'orig', 'photo', 'comment', NULL, NULL, 11, 9, 'discovered', $1),
			('00000000-0000-0000-0000-0000000000a3', 'f3', 'orig', 'cover', 'page', 8, NULL, NULL, 8, 'discovered', NULL),
			('00000000-0000-0000-0000-0000000000a4', 'f4', 'orig', 'photo', 'post', NULL, 2, NULL, 8, 'discovered', NULL)`, []any{person}},
		// Page 8, scheduled under its vanity (before its id was known) and
		// under its id, with a job that names it by vanity.
		query{`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ('v:brand8', NULL, 3600, now()), ('id:8', 8, 3600, now())`, nil},
		query{`INSERT INTO jobs (job_id, kind, lane, mode, page_ref, params, status) VALUES (gen_random_uuid(), 'scheduled', 1, 'full', 'v:brand8', '{}', 'completed')`, nil},
		// Discovery's mentions of page 8 (by id, by its vanity) and of another.
		query{`INSERT INTO discovery_keywords (id, term, normalized, language) VALUES (1, 'Erbil', 'erbil', 'en')`, nil},
		query{`INSERT INTO discovery_mentions (keyword_id, post_fb_id, owner_id, owner_ref, owner_kind, page_ref, matched_existing)
			VALUES (1, 'p1', 8, 'id:8', 'page', 'id:8', true), (1, 'p2', NULL, 'v:brand8', 'page', 'v:brand8', true),
				(1, 'p3', 7, 'v:other', 'page', 'v:other', false)`, nil},
		// The person's request (their commenter row has their id) and the page's.
		query{`INSERT INTO erasure_requests (id, subject_type, author_key, input, status) VALUES (gen_random_uuid(), 'author', $1, '{}', 'pending')`, []any{person}},
		query{`INSERT INTO erasure_requests (id, subject_type, page_id, input, status) VALUES (gen_random_uuid(), 'page', 8, '{}', 'pending')`, nil},
	)

	rec := &recorder{fail: errors.New("kafka is down")}
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply, Republisher: rec}
	pass(t, db, e)
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'pending' AND passes = 0 AND attempts = 1`, nil})
	rec.fail = nil
	pass(t, db, e)
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'pending' AND passes = 1 AND attempts = 0`, nil})
	for _, id := range []int64{1, 2, 3, 4} {
		if !slices.Contains(rec.posts, id) {
			t.Errorf("post %d not republished: %v", id, rec.posts)
		}
	}
	for _, id := range []int64{10, 11, 20} {
		if !slices.Contains(rec.comments, id) {
			t.Errorf("comment %d not republished: %v", id, rec.comments)
		}
	}
	if !slices.Contains(rec.accounts, 100001) || !slices.Contains(rec.accounts, 8) {
		t.Errorf("tombstones: %v", rec.accounts)
	}
	pass(t, db, e)

	repP, rep8 := replacement(t, db, `subject_type = 'author'`), replacement(t, db, `subject_type = 'page'`)
	if repP == rep8 {
		t.Fatal("two accounts share a replacement")
	}
	synP, syn8 := SyntheticID(repP), SyntheticID(rep8)
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done' AND passes = 2
		AND NOT input ?| array['author_id', 'account_ref', 'refs'] AND stats ? 'first' AND stats ? 'second'`, nil})
	check(t, db, 1,
		query{`SELECT count(*) FROM suppression WHERE subject_type = 'author' AND subject_key = $1 AND replacement_id = $2 AND synthetic_id = $3`,
			[]any{hexKey(person), repP, synP}},
		query{`SELECT count(*) FROM suppression WHERE subject_type = 'author' AND subject_key = $1 AND replacement_id = $2 AND synthetic_id = $3`,
			[]any{hexKey(AccountKey(key, 8)), rep8, syn8}},
		// The person's content, naming the replacement.
		query{`SELECT count(*) FROM comments WHERE comment_id = 11 AND author_id = $1 AND extra IS NULL AND text = 'the person, in the thread'`, []any{repP}},
		query{`SELECT count(*) FROM comments WHERE comment_id = 10 AND text_ranges->0->>'entity_id' = $1 AND NOT text_ranges->0 ?| array['name', 'url']
			AND text_ranges->0->>'offset' = '0' AND text_ranges->1->>'entity_id' = '100002' AND text = 'Erased: thanks'`, []any{repP}},
		query{`SELECT count(*) FROM posts WHERE post_id = 1 AND text_ranges->0->>'entity_id' = $1 AND text = 'hi Erased'`, []any{repP}},
		query{`SELECT count(*) FROM posts WHERE post_id = 3 AND jsonb_array_length(coauthors) = 3
			AND coauthors->1 = jsonb_build_object('id', $1::text, 'type', 'User') AND coauthors->>2 IS NOT NULL`, []any{repP}},
		query{`SELECT count(*) FROM posts WHERE post_id = 4 AND page_id = 7 AND author_id = $1 AND author_name IS NULL AND author_url IS NULL
			AND text = 'my words'`, []any{repP}},
		query{`SELECT count(*) FROM media WHERE media_id = '00000000-0000-0000-0000-0000000000a2' AND page_id = 9`, nil},
		// The page's content, under its stand-in number.
		query{`SELECT count(*) FROM posts WHERE post_id = 2 AND page_id = $1 AND permalink = 'https://www.facebook.com/2' AND story_id IS NULL
			AND extra IS NULL AND text = 'the page speaks'`, []any{syn8}},
		query{`SELECT count(*) FROM post_index WHERE post_id = 2 AND page_id = $1`, []any{syn8}},
		query{`SELECT count(*) FROM post_metrics WHERE page_id = $1`, []any{syn8}},
		query{`SELECT count(*) FROM post_metrics WHERE page_id = 9`, nil},
		query{`SELECT count(*) FROM comments WHERE comment_id = 20 AND page_id = $1 AND url = 'https://www.facebook.com/2?comment_id=20'
			AND text = 'on the page'`, []any{syn8}},
		query{`SELECT count(*) FROM media WHERE media_id = '00000000-0000-0000-0000-0000000000a4' AND page_id = $1`, []any{syn8}},
		query{`SELECT count(*) FROM jobs WHERE page_ref = $1 AND page_id = $2`, []any{rep8, syn8}},
		query{`SELECT count(*) FROM discovery_mentions WHERE owner_ref = 'v:other'`, nil},
	)
	// Their personal data, and every trace of their plain ids.
	check(t, db, 0,
		query{`SELECT count(*) FROM pages`, nil},
		query{`SELECT count(*) FROM page_snapshots`, nil},
		query{`SELECT count(*) FROM comment_authors`, nil},
		query{`SELECT count(*) FROM media WHERE kind IN ('profile_pic', 'cover')`, nil},
		query{`SELECT count(*) FROM page_schedule`, nil},
		query{`SELECT count(*) FROM discovery_mentions WHERE owner_ref <> 'v:other'`, nil},
		query{`SELECT count(*) FROM posts WHERE page_id = 8 OR author_id = '100001' OR coauthors @> '[{"id":"100001"}]'
			OR text_ranges @> '[{"entity_id":"100001"}]' OR author_name IS NOT NULL`, nil},
		query{`SELECT count(*) FROM comments WHERE page_id = 8 OR author_id = '100001' OR text_ranges @> '[{"entity_id":"100001"}]'`, nil},
		query{`SELECT count(*) FROM post_metrics WHERE page_id = 8`, nil},
		query{`SELECT count(*) FROM jobs WHERE page_ref LIKE 'v:%' OR page_id = 8`, nil},
	)
}

// An erasure that couldn't send a profile picture's deletion event leaves
// the row as it was, so the retried pass finds the picture again, sends
// it, and deletes the row. The photo in the author's comment stays.
func TestErasureMediaEventsAreNotLost(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	down, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}}, kgo.RecordDeliveryTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	up, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer up.Close()
	run(t, db,
		query{`INSERT INTO media (media_id, fb_media_id, variant, kind, owner_type, page_id, status, author_key, s3_bucket, s3_key) VALUES
			('00000000-0000-0000-0000-0000000000b1', 'f1', 'orig', 'profile_pic', 'account', NULL, 'ready', '\xcc', 'media', 'media/00/b1.jpg'),
			('00000000-0000-0000-0000-0000000000b2', 'f2', 'orig', 'photo', 'comment', 7, 'ready', '\xcc', 'media', 'media/00/b2.jpg')`, nil},
		query{`INSERT INTO erasure_requests (id, subject_type, author_key, input, status) VALUES (gen_random_uuid(), 'author', '\xcc', '{}', 'pending')`, nil},
	)
	status := func() (picture, photo, request string, passes int) {
		_ = db.QueryRow(ctx, `SELECT status FROM media WHERE kind = 'profile_pic'`).Scan(&picture)
		_ = db.QueryRow(ctx, `SELECT status FROM media WHERE kind = 'photo'`).Scan(&photo)
		_ = db.QueryRow(ctx, `SELECT status, passes FROM erasure_requests`).Scan(&request, &passes)
		return
	}
	pass(t, db, &Eraser{DB: db, Producer: down, Mode: ModeApply})
	if m, p, r, n := status(); m != "ready" || p != "ready" || r != "pending" || n != 0 {
		t.Fatalf("with Kafka down: picture %q, photo %q, request %q after %d passes", m, p, r, n)
	}
	pass(t, db, &Eraser{DB: db, Producer: up, Mode: ModeApply})
	if m, p, r, n := status(); m != "" || p != "ready" || r != "pending" || n != 1 {
		t.Fatalf("after the retry: picture %q, photo %q, request %q after %d passes", m, p, r, n)
	}
}

// An erasure removes the account from the mentions flow: its rows by id and
// by every handle the flow knew it by (or the request named), its profile
// and schedule, and those handles suppressed (keyed) under its
// replacement. The second pass finds what came in since by the references
// the first kept, and the request drops them once done. A page's mentions
// of others stay, under its stand-in number; other accounts stay.
func TestErasureCoversMentions(t *testing.T) {
	db := testenv.Postgres(t)
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply}
	const page, other = int64(100064000000222), int64(100000000000333)
	run(t, db,
		query{`INSERT INTO checked_accounts (account_ref, account_id, source, status, first_seen_at, last_seen_at) VALUES
			('id:100000000000111', 100000000000111, 'mention', 'public', now(), now()),
			('v:the.person', 100000000000111, 'mention', 'private', now(), now()),
			('v:linked.only', NULL, 'mention', 'unchecked', now(), now()),
			('id:100064000000222', 100064000000222, 'mention', 'listed', now(), now()),
			('v:the.page', NULL, 'mention', 'unchecked', now(), now()),
			('id:100000000000333', 100000000000333, 'mention', 'unchecked', now(), now())`, nil},
		query{`UPDATE checked_accounts SET pages = 2 WHERE account_ref = 'id:100000000000333'`, nil},
		query{`INSERT INTO mention_pages (account_ref, page_id, mentions, last_seen_at) VALUES
			('v:the.person', 9, 1, now()), ('id:100000000000333', 100064000000222, 1, now()), ('id:100000000000333', 9, 1, now())`, nil},
		query{`INSERT INTO mention_events (account_ref, account_id, kind, via, page_id, post_id, seen_at) VALUES
			('v:the.person', NULL, 'profile', 'link', 9, 1, now()), ('id:100000000000333', 100000000000333, 'profile', 'tag', 100064000000222, 2, now())`, nil},
		query{`INSERT INTO pages (page_id, vanity, status) VALUES (100064000000222, 'The.Page', 'active'), (100000000000111, 'The.Person', 'active')`, nil},
		query{`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, source) VALUES
			('id:100000000000111', 100000000000111, 3600, now(), 'mention'), ('v:linked.only', NULL, 3600, now(), 'mention')`, nil},
	)
	request := func(subject string, authorKey []byte, pageID *int64, input string) {
		t.Helper()
		run(t, db, query{`INSERT INTO erasure_requests (id, subject_type, author_key, page_id, input, status)
			VALUES ($1, $2, $3, $4, $5, 'pending')`, []any{uuid.New(), subject, authorKey, pageID, input}})
	}

	request("author", AuthorKey(key, "100000000000111"), nil, `{"author_id": "100000000000111"}`)
	pass(t, db, e)
	rep := replacement(t, db, `author_key = $1`, AuthorKey(key, "100000000000111"))
	check(t, db, 0,
		query{`SELECT count(*) FROM checked_accounts WHERE account_ref IN ('id:100000000000111', 'v:the.person')`, nil},
		query{`SELECT count(*) FROM mention_pages WHERE account_ref = 'v:the.person'`, nil},
		query{`SELECT count(*) FROM mention_events WHERE account_ref = 'v:the.person'`, nil},
		query{`SELECT count(*) FROM pages WHERE page_id = 100000000000111`, nil},
		query{`SELECT count(*) FROM page_schedule WHERE page_ref = 'id:100000000000111'`, nil},
	)
	check(t, db, 1, query{`SELECT count(*) FROM suppression WHERE subject_type = 'author' AND subject_key = $1 AND replacement_id = $2`,
		[]any{hexKey(RefKey(key, "v:the.person")), rep}})
	// The mention checker saw the person's link again before the second pass.
	run(t, db, query{`INSERT INTO checked_accounts (account_ref, source, status, first_seen_at, last_seen_at)
		VALUES ('v:the.person', 'mention', 'unchecked', now(), now())`, nil})
	pass(t, db, e)
	check(t, db, 0, query{`SELECT count(*) FROM checked_accounts WHERE account_ref = 'v:the.person'`, nil})
	check(t, db, 1, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done' AND NOT input ?| array['author_id', 'refs']`, nil})

	// A person known by a link only: the request names it.
	request("author", RefKey(key, "v:linked.only"), nil, `{"account_ref": "v:linked.only"}`)
	pass(t, db, e)
	pass(t, db, e)
	check(t, db, 0,
		query{`SELECT count(*) FROM checked_accounts WHERE account_ref = 'v:linked.only'`, nil},
		query{`SELECT count(*) FROM page_schedule WHERE page_ref = 'v:linked.only'`, nil},
	)

	// The page: its rows, by id and vanity, go; its mentions of others stay.
	pid := page
	request("page", nil, &pid, `{"page_id": 100064000000222}`)
	pass(t, db, e)
	pass(t, db, e)
	syn := SyntheticID(replacement(t, db, `page_id = $1`, page))
	check(t, db, 0,
		query{`SELECT count(*) FROM checked_accounts WHERE account_ref IN ('id:100064000000222', 'v:the.page')`, nil},
		query{`SELECT count(*) FROM mention_pages WHERE page_id = $1`, []any{page}},
		query{`SELECT count(*) FROM mention_events WHERE page_id = $1`, []any{page}},
		query{`SELECT count(*) FROM pages`, nil},
	)
	check(t, db, 1,
		query{`SELECT count(*) FROM mention_pages WHERE page_id = $1 AND account_ref = 'id:100000000000333'`, []any{syn}},
		query{`SELECT count(*) FROM mention_events WHERE page_id = $1 AND account_id = $2`, []any{syn, other}},
		query{`SELECT count(*) FROM mention_pages WHERE page_id = 9`, nil},
	)
	check(t, db, 2, query{`SELECT pages FROM checked_accounts WHERE account_id = $1`, []any{other}})
	check(t, db, 3, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done'`, nil})
}

// The migration gives existing entries the stand-in number Go gives.
func TestSyntheticIDMatchesTheMigration(t *testing.T) {
	db := testenv.Postgres(t)
	for _, rep := range []string{"fb:account:erased:00000000000000000000000000000000", NewReplacement(), NewReplacement(), NewReplacement()} {
		var got int64
		// The expression in 00022_erasure_personal_data.sql.
		if err := db.QueryRow(context.Background(), `SELECT -greatest(
			(('x' || encode(substring(sha256(convert_to($1::text, 'UTF8')) FROM 1 FOR 8), 'hex'))::bit(64)::bigint >> 1)
				& 9223372036854775807, 1)`, rep).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if want := SyntheticID(rep); got != want || got >= 0 {
			t.Errorf("%s: SQL %d, Go %d", rep, got, want)
		}
	}
}

func hexKey(k []byte) string { return hex.EncodeToString(k) }

// A post filed under the account's own number (an account read as a post,
// before the parser refused it) isn't kept under the replacement: its ID is
// the account's. It goes with its counts; the comments on it stay, under the
// stand-in number, without the ids and link that hold the old one, and are
// republished; its media stays, naming no post. That holds for one on the account's page and
// one on another's, for rows post_index doesn't know, for a comment written
// again between the passes, and for a replacement the platform's takes over.
func TestErasureDropsPostsFiledUnderTheAccountsNumber(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	const page, author = int64(100064000000777), int64(100001000000888)
	created := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(ctx, db, table, created); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.EnsurePartitionFor(ctx, db, "post_metrics", time.Now()); err != nil {
		t.Fatal(err)
	}
	comment := query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, graph_id, feedback_id, url, extra, depth, author_key, text, content_hash, first_seen_at, last_seen_at)
		VALUES ($1, $2, 70, $2, 'Y29tbWVudDox', 'ZmVlZGJhY2s6MQ==', 'https://www.facebook.com/' || $2::bigint || '?comment_id=70', '{"k":1}', 0, '\xbb', 'someone''s words', '\x01', now(), now())`,
		[]any{created, page}}
	run(t, db,
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, permalink, content_hash, first_seen_at, last_seen_at) VALUES
			($1, $2, $2, 'status', 'the account as a post', 'https://www.facebook.com/' || $2::bigint, '\x01', now(), now()),
			($1::timestamptz - interval '1 minute', $2, $2, 'status', 'again, at another time', NULL, '\x01', now(), now()),
			($1, $3, 7, 'status', 'a writer as a post on another page', NULL, '\x01', now(), now()),
			($1::timestamptz - interval '1 minute', $3, 7, 'status', 'again, unknown to post_index', NULL, '\x01', now(), now()),
			($1, 31, $2, 'status', 'a real post', NULL, '\x01', now(), now())`, []any{created, page, author}},
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, shared_post_id, shared_post_url, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 32, 7, 'share', $2, 'https://www.facebook.com/' || $2::bigint, '\x01', now(), now())`, []any{created, page}},
		query{`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES ($2, $2, $1), ($3, 7, $1), (31, $2, $1), (32, 7, $1)`, []any{created, page, author}},
		query{`INSERT INTO post_metrics (post_id, captured_at, page_id) VALUES ($1, now(), $1), ($2, now(), 7), (31, now(), $1)`, []any{page, author}},
		query{`INSERT INTO post_refresh (post_id, page_id, post_created_at, next_refresh_at) VALUES ($1, 7, now(), now())`, []any{author}},
		comment,
		query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, text, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, 80, 7, 0, '\xbb', 'on the writer', '\x01', now(), now()), ($1, 31, 71, $3, 0, '\xbb', 'on the real post', '\x01', now(), now())`, []any{created, author, page}},
		query{`INSERT INTO media (media_id, fb_media_id, variant, kind, owner_type, owner_id, post_id, comment_id, page_id, status) VALUES
			('00000000-0000-0000-0000-0000000000c1', 'f1', 'orig', 'photo', 'post', $1, $1, NULL, $1, 'discovered'),
			('00000000-0000-0000-0000-0000000000c2', 'f2', 'orig', 'photo', 'comment', 70, $1, 70, $1, 'discovered')`, []any{page}},
		query{`INSERT INTO mention_events (account_ref, account_id, kind, via, page_id, post_id, seen_at) VALUES ('id:9', 9, 'profile', 'tag', $1, $1, now())`, []any{page}},
		query{`INSERT INTO checked_accounts (account_ref, account_id, source, status, first_page_id, first_post_id, first_seen_at, last_seen_at)
			VALUES ('id:9', 9, 'mention', 'unchecked', $1, $1, now(), now())`, []any{page}},
		query{`INSERT INTO discovery_keywords (id, term, normalized, language) VALUES (1, 'Erbil', 'erbil', 'en')`, nil},
		query{`INSERT INTO discovery_mentions (keyword_id, post_fb_id, owner_ref, owner_kind, matched_existing) VALUES (1, $1::bigint::text, 'v:other', 'page', false)`, []any{page}},
		query{`INSERT INTO erasure_requests (id, subject_type, page_id, input, status) VALUES (gen_random_uuid(), 'page', $1, '{}', 'pending')`, []any{page}},
		query{`INSERT INTO erasure_requests (id, subject_type, author_key, input, status) VALUES (gen_random_uuid(), 'author', $1, '{"author_id": "100001000000888"}', 'pending')`,
			[]any{AuthorKey(key, "100001000000888")}},
	)
	rec := &recorder{}
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply, Republisher: rec}
	gone := func(syn int64) {
		t.Helper()
		check(t, db, 0,
			query{`SELECT count(*) FROM posts WHERE post_id IN ($1, $2) OR shared_post_id = $1 OR shared_post_url LIKE '%' || $1::bigint || '%'
				OR permalink LIKE '%' || $1::bigint || '%'`, []any{page, author}},
			query{`SELECT count(*) FROM post_index WHERE post_id IN ($1, $2)`, []any{page, author}},
			query{`SELECT count(*) FROM post_metrics WHERE post_id IN ($1, $2)`, []any{page, author}},
			query{`SELECT count(*) FROM post_refresh`, nil},
			query{`SELECT count(*) FROM comments WHERE post_id IN ($1, $2) OR page_id = $1 OR url LIKE '%' || $1::bigint || '%'`, []any{page, author}},
			query{`SELECT count(*) FROM media WHERE post_id = $1 OR owner_id = $1 OR page_id = $1`, []any{page}},
			query{`SELECT count(*) FROM mention_events WHERE post_id = $1`, []any{page}},
			query{`SELECT count(*) FROM checked_accounts WHERE first_post_id = $1 OR first_page_id = $1`, []any{page}},
			query{`SELECT count(*) FROM discovery_mentions`, nil},
		)
		check(t, db, 1,
			query{`SELECT count(*) FROM comments WHERE comment_id = 70 AND post_id = $1 AND page_id = $1 AND text = 'someone''s words'
				AND num_nulls(graph_id, feedback_id, url, extra) = 4`, []any{syn}},
			query{`SELECT count(*) FROM comments WHERE comment_id = 71 AND post_id = 31`, nil},
			query{`SELECT count(*) FROM comments WHERE comment_id = 80 AND post_id < 0 AND page_id = 7 AND text = 'on the writer'`, nil},
			query{`SELECT count(*) FROM posts WHERE post_id = 31 AND page_id = $1 AND text = 'a real post'`, []any{syn}},
			query{`SELECT count(*) FROM posts WHERE post_id = 32 AND post_type = 'share'`, nil},
			query{`SELECT count(*) FROM post_metrics WHERE post_id = 31`, nil},
			query{`SELECT count(*) FROM media WHERE fb_media_id = 'f1' AND page_id = $1 AND num_nulls(post_id, owner_id) = 2`, []any{syn}},
			query{`SELECT count(*) FROM media WHERE fb_media_id = 'f2' AND page_id = $1 AND post_id IS NULL AND owner_id = 70 AND comment_id = 70`, []any{syn}},
		)
	}
	pass(t, db, e)
	rep := replacement(t, db, `subject_type = 'page'`)
	gone(SyntheticID(rep))
	if slices.Contains(rec.posts, page) || slices.Contains(rec.posts, author) {
		t.Errorf("republished as a post: %v", rec.posts)
	}
	for _, id := range []int64{31, 32} {
		if !slices.Contains(rec.posts, id) {
			t.Errorf("post %d not republished: %v", id, rec.posts)
		}
	}
	for _, id := range []int64{70, 71, 80} {
		if !slices.Contains(rec.comments, id) {
			t.Errorf("comment %d not republished: %v", id, rec.comments)
		}
	}
	run(t, db, comment) // in flight during the first pass
	pass(t, db, e)
	gone(SyntheticID(rep))
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done'`, nil})

	// The platform's request for the same account brings its own replacement.
	next := NewReplacement()
	run(t, db, query{`INSERT INTO erasure_requests (id, subject_type, source, author_key, input, status, replacement_id)
		VALUES (gen_random_uuid(), 'account', 'lifecycle', $1, '{"author_id": "100064000000777"}', 'pending', $2)`, []any{AccountKey(key, page), next}})
	pass(t, db, e)
	pass(t, db, e)
	gone(SyntheticID(next))
}

// A share of an erased account's post keeps its words and the shared post's
// ID, and loses the link, which holds the account's handle or number. It is
// found by the shared post (the account's own, or one it wrote on another
// page) or by the link (a post fbs doesn't hold). Shares of other accounts'
// posts keep theirs. A pass that couldn't send them sends them again.
func TestErasureUnlinksSharesOfTheAccountsPosts(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	const page = int64(100064000000777)
	created := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	if err := store.EnsurePartitionFor(ctx, db, "posts", created); err != nil {
		t.Fatal(err)
	}
	post := func(id, pageID int64, author any) query {
		return query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, author_id, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, $3, 'status', $4, '\x01', now(), now())`, []any{created, id, pageID, author}}
	}
	share := func(id int64, of, link any) query {
		return query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, shared_post_id, shared_post_url, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, 9, 'share', 'worth reading', $3, $4, '\x01', now(), now())`, []any{created, id, of, link}}
	}
	shares := map[int64]struct {
		of, link any
		unlinked bool
	}{
		51: {int64(41), "https://www.facebook.com/reel/41", true},                 // the page's post: known by its ID only
		52: {int64(42), "https://www.facebook.com/other.page/posts/42", true},     // the page wrote it on another page
		53: {int64(901), "https://www.facebook.com/The.Page/posts/pfbid0a", true}, // not stored here: the handle
		54: {int64(902), "https://www.facebook.com/permalink.php?story_fbid=902&id=100064000000777", true},
		55: {nil, "https://www.facebook.com/photo.php?fbid=903&set=pb.100064000000777.-2207520000", true},
		56: {int64(41), nil, true},                                             // no link to clear, but it was sent with its owner
		57: {int64(43), "https://www.facebook.com/other.page/posts/43", false}, // another page's post
		58: {int64(904), "https://www.facebook.com/the.page.fans/posts/904", false},
		59: {int64(905), "https://www.facebook.com/reel/1000640000007771", false},
		60: {int64(44), "https://www.facebook.com/a.guest/posts/44", false}, // a guest's post on the page
	}
	run(t, db, post(41, page, nil), post(42, 7, "100064000000777"), post(43, 7, nil), post(44, page, "100000000000555"),
		query{`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES (41, $2, $1), (42, 7, $1), (43, 7, $1), (44, $2, $1)`, []any{created, page}},
		query{`INSERT INTO pages (page_id, vanity, name) VALUES ($1, 'The.Page', 'The Page')`, []any{page}},
		query{`INSERT INTO erasure_requests (id, subject_type, page_id, input, status) VALUES (gen_random_uuid(), 'page', $1, '{}', 'pending')`, []any{page}})
	for id, s := range shares {
		run(t, db, share(id, s.of, s.link))
	}
	stored := func(when string) {
		t.Helper()
		for id, s := range shares {
			var of *int64
			var link *string
			var text string
			if err := db.QueryRow(ctx, `SELECT shared_post_id, shared_post_url, text FROM posts WHERE post_id = $1`, id).Scan(&of, &link, &text); err != nil {
				t.Fatal(err)
			}
			if (link == nil) != s.unlinked || (of == nil) != (s.of == nil) || text != "worth reading" {
				t.Errorf("%s, share %d: post %v, link kept %v, text %q", when, id, of, link != nil, text)
			}
		}
	}
	rec := &recorder{fail: errors.New("kafka is down")}
	e := &Eraser{DB: db, Producer: prod, HMACKey: []byte("secret"), Mode: ModeRecord, Republisher: rec}
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	check(t, db, 9, query{`SELECT count(*) FROM posts WHERE shared_post_url IS NOT NULL`, nil}) // record: nothing changes
	e.Mode = ModeApply
	pass(t, db, e)
	stored("not sent")
	rec.fail = nil
	pass(t, db, e)
	for id, s := range shares {
		if slices.Contains(rec.posts, id) != s.unlinked {
			t.Errorf("share %d sent again: %v, want %v", id, !s.unlinked, s.unlinked)
		}
	}
	run(t, db, query{`UPDATE posts SET shared_post_url = 'https://www.facebook.com/the.page/posts/pfbid0a' WHERE post_id = 53`, nil}) // in flight
	pass(t, db, e)
	stored("done")
	check(t, db, 1, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done' AND NOT input ?| array['refs', 'shares']`, nil})
}
