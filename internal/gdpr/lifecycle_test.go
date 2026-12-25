package gdpr

import (
	"context"
	"testing"
	"time"

	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// take takes a record sent now.
func (l *Lifecycle) take(ctx context.Context, value []byte) (string, error) {
	return l.takeAt(ctx, value, time.Now())
}

func erasureRecord(platform string, st lifecyclev1.SubjectType, subject, rep string) []byte {
	return erasureRequest(uuid.NewString(), platform, st, subject, rep)
}

func erasureRequest(id, platform string, st lifecyclev1.SubjectType, subject, rep string) []byte {
	b, err := proto.Marshal(&lifecyclev1.Erasure{EventId: uuid.NewString(), RequestId: id, Platform: platform,
		SubjectType: st, SubjectId: subject, OwnerOrderRef: "D-098/r1", RequestedAt: timestamppb.Now(),
		Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA, ReplacementId: rep})
	if err != nil {
		panic(err)
	}
	return b
}

// The platform's requests: in record mode only counted; in apply mode a
// Facebook account's is queued once (a replay changes nothing), by its
// number or the handle it is known by, and the rest are counted and left.
func TestLifecycleQueuesFacebookAccounts(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	key := []byte("secret")
	const account = lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT
	rep := NewReplacement()
	byNumber := erasureRecord("fb", account, "fb:account:100001", rep)
	byHandle := erasureRecord("fb", account, "fb:account:The.Person", NewReplacement())
	queued := func() int {
		t.Helper()
		var n int
		if err := db.QueryRow(ctx, `SELECT count(*) FROM erasure_requests`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	take := func(l *Lifecycle, b []byte, want string) {
		t.Helper()
		if got, err := l.take(ctx, b); err != nil || got != want {
			t.Errorf("take = %q (%v), want %q", got, err, want)
		}
	}

	l := &Lifecycle{DB: db, HMACKey: key, Mode: ModeRecord, Production: true}
	take(l, byNumber, "recorded")
	if n := queued(); n != 0 {
		t.Fatalf("record mode queued %d requests", n)
	}
	if _, err := (&Lifecycle{DB: db, Mode: ModeApply}).take(ctx, byNumber); err == nil {
		t.Error("apply mode without the key queued a request")
	}

	l.Mode = ModeApply
	take(l, nil, "invalid")
	take(l, []byte{0xff, 0xff}, "invalid")
	take(l, erasureRecord("fb", account, "fb:account:100001", ""), "invalid")
	take(l, erasureRecord("fb", account, "fb:account:erased:abc", rep), "invalid")
	take(l, erasureRecord("ig", account, "ig:account:5", "ig:account:erased:x1"), "other_platform")
	take(l, erasureRecord("", lifecyclev1.SubjectType_SUBJECT_TYPE_PERSON, "person:1", ""), "person")
	// Those of a Facebook account are kept as refused, to be answered,
	// with nothing of what they name; the rest aren't fbs's to answer.
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'failed' AND refusal = 'invalid' AND completed_at IS NOT NULL
		AND author_key IS NULL AND replacement_id IS NULL AND request_ref IS NULL AND input = '{}'`, nil})
	run(t, db, query{`DELETE FROM erasure_requests`, nil})
	take(l, byNumber, "queued")
	take(l, byNumber, "replay")
	take(l, byHandle, "queued")
	if n := queued(); n != 2 {
		t.Fatalf("%d requests queued, want 2", n)
	}
	check(t, db, 1,
		query{`SELECT count(*) FROM erasure_requests WHERE subject_type = 'account' AND source = 'lifecycle' AND status = 'pending'
			AND author_key = $1 AND input->>'author_id' = '100001' AND request_ref = 'D-098/r1' AND replacement_id = $2`,
			[]any{AuthorKey(key, "100001"), rep}},
		query{`SELECT count(*) FROM erasure_requests WHERE author_key = $1 AND input->>'account_ref' = 'v:the.person'`,
			[]any{RefKey(key, "v:the.person")}},
	)
}

// An account fbs erased on its own request (the API's) and the platform
// then erases takes the platform's replacement: the suppression entries,
// the content that went out under fbs's own and its posts' stand-in number
// all move to the platform's.
func TestLifecycleReplacementTakesOver(t *testing.T) {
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
	run(t, db,
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, author_id, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 1, 100001, 'status', 'on my profile', '100001', '\x01', now(), now()),
				($1, 2, 7, 'status', 'elsewhere', '100001', '\x01', now(), now())`, []any{created}},
		query{`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES (1, 100001, $1), (2, 7, $1)`, []any{created}},
		query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, author_id, text, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 2, 20, 7, 0, $2, '100001', 'my comment', '\x01', now(), now())`, []any{created, person}},
		query{`INSERT INTO erasure_requests (id, subject_type, author_key, input, status) VALUES (gen_random_uuid(), 'author', $1, '{"author_id":"100001"}', 'pending')`,
			[]any{person}},
	)
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply}
	pass(t, db, e)
	pass(t, db, e)
	own := replacement(t, db, `source = 'api'`)
	check(t, db, 1, query{`SELECT count(*) FROM posts WHERE post_id = 1 AND page_id = $1 AND author_id = $2`, []any{SyntheticID(own), own}})

	rep := NewReplacement()
	l := &Lifecycle{DB: db, HMACKey: key, Mode: ModeApply}
	if got, err := l.take(ctx, erasureRecord("fb", lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, "fb:account:100001", rep)); err != nil || got != "queued" {
		t.Fatalf("take = %q (%v)", got, err)
	}
	pass(t, db, e)
	pass(t, db, e)
	syn := SyntheticID(rep)
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done'`, nil})
	check(t, db, 1,
		query{`SELECT count(*) FROM suppression WHERE subject_key = $1 AND replacement_id = $2 AND synthetic_id = $3`, []any{hexKey(person), rep, syn}},
		query{`SELECT count(*) FROM posts WHERE post_id = 1 AND page_id = $1 AND author_id = $2`, []any{syn, rep}},
		query{`SELECT count(*) FROM post_index WHERE post_id = 1 AND page_id = $1`, []any{syn}},
		query{`SELECT count(*) FROM posts WHERE post_id = 2 AND page_id = 7 AND author_id = $1`, []any{rep}},
		query{`SELECT count(*) FROM comments WHERE comment_id = 20 AND author_id = $1`, []any{rep}},
	)
	check(t, db, 0,
		query{`SELECT count(*) FROM suppression WHERE replacement_id = $1`, []any{own}},
		query{`SELECT count(*) FROM posts WHERE author_id = $1 OR page_id = $2`, []any{own, SyntheticID(own)}},
	)
}

const fbAccount = lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT

// fbs's own check of the subject's ID, and a request whose reference would
// name the account or its replacement in the answer: it is carried out, and
// kept without the reference, so never answered.
func TestLifecycleReferencesAndIDs(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	l := &Lifecycle{DB: db, HMACKey: []byte("secret"), Mode: ModeApply, Production: true}
	const rep = "fb:account:erased:0a1b2c3d4e5f"
	for native, want := range map[string]string{
		"100001": "queued", "4": "queued", "The.Person": "queued",
		"0": "invalid", "-5": "invalid", "007": "invalid", "+100001": "invalid", "99999999999999999999": "invalid",
		"abc": "invalid", "profile.php": "invalid", "some/one": "invalid",
	} {
		if got, err := l.take(ctx, erasureRecord("fb", fbAccount, "fb:account:"+native, rep)); err != nil || got != want {
			t.Errorf("%q: %q (%v), want %q", native, got, err, want)
		}
	}
	run(t, db, query{`DELETE FROM erasure_requests`, nil})
	for i, id := range []string{"fb:account:100001", "er-100001", "er-The.Person", "er-0A1B2C3D4E5F", "person:7"} {
		native := "100001"
		if i == 2 {
			native = "the.person"
		}
		if got, err := l.take(ctx, erasureRequest(id, "fb", fbAccount, "fb:account:"+native, rep)); err != nil || got != "queued" && got != "replay" {
			t.Errorf("%q: %q (%v)", id, got, err)
		}
		// An invalid one that can't be answered isn't kept.
		if got, err := l.take(ctx, erasureRequest(id, "fb", fbAccount, "fb:account:"+native, "")); err != nil || got != "invalid" {
			t.Errorf("%q, invalid: %q (%v)", id, got, err)
		}
	}
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE request_id = '' AND status = 'pending'`, nil})
	// Without the replacement, the fourth reference names nothing: refused.
	check(t, db, 1, query{`SELECT count(*) FROM erasure_requests WHERE request_id <> ''`, nil})
}

// A second request for an account waits for the first and is carried out
// too. A failed one is queued again when its record comes again, unless a
// later request took over; one done is only answered again.
func TestLifecycleRequestsForOneAccount(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	l := &Lifecycle{DB: db, HMACKey: key, Mode: ModeApply}
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply}
	rep1, rep2 := NewReplacement(), NewReplacement()
	first := erasureRequest("er-1", "fb", fbAccount, "fb:account:100001", rep1)
	second := erasureRequest("er-2", "fb", fbAccount, "fb:account:100001", rep2)
	take := func(b []byte, want string) {
		t.Helper()
		if got, err := l.take(ctx, b); err != nil || got != want {
			t.Fatalf("take = %q (%v), want %q", got, err, want)
		}
	}
	// The person's own entry on the list (a replacement has one, too).
	const listed = `SELECT count(*) FROM suppression WHERE replacement_id = $1 AND subject_key = $2`
	person := hexKey(AuthorKey(key, "100001"))
	is := func(id, want string) {
		t.Helper()
		check(t, db, 1, query{`SELECT count(*) FROM erasure_requests WHERE request_id = $1 AND status || ' ' || passes = $2`, []any{id, want}})
	}
	take(first, "queued")
	take(second, "queued")
	pass(t, db, e)
	is("er-1", "pending 1")
	is("er-2", "pending 0")
	pass(t, db, e)
	is("er-1", "done 2")
	is("er-2", "pending 0")
	check(t, db, 1, query{listed, []any{rep1, person}})
	pass(t, db, e)
	pass(t, db, e)
	is("er-2", "done 2")
	check(t, db, 1, query{listed, []any{rep2, person}})
	check(t, db, 0, query{`SELECT count(*) FROM suppression WHERE replacement_id = $1`, []any{rep1}})

	run(t, db, query{`UPDATE erasure_requests SET outcome_sent_at = now()`, nil})
	take(first, "replay")
	check(t, db, 1, query{`SELECT count(*) FROM erasure_requests WHERE outcome_sent_at IS NULL AND request_id = 'er-1'`, nil})
	run(t, db, query{`UPDATE erasure_requests SET status = 'failed', attempts = 12, error = 'x'`, nil})
	take(first, "replay") // er-2 took over
	is("er-1", "failed 2")
	take(second, "queued")
	is("er-2", "pending 0")
	check(t, db, 1, query{`SELECT count(*) FROM erasure_requests WHERE attempts = 0 AND error IS NULL AND outcome_sent_at IS NULL
		AND input->>'author_id' = '100001'`, nil})
}

// A replacement that stands for another account already is refused: nothing
// is changed, and the request keeps nothing of its subject.
func TestReplacementTaken(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	l := &Lifecycle{DB: db, HMACKey: key, Mode: ModeApply}
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply}
	rep := NewReplacement()
	run(t, db, query{`INSERT INTO comment_authors (author_key, author_id, name, first_seen_at, last_seen_at) VALUES ($1, '100002', 'Other', now(), now())`,
		[]any{AuthorKey(key, "100002")}})
	for _, b := range [][]byte{
		erasureRequest("er-1", "fb", fbAccount, "fb:account:100001", rep),
		erasureRequest("er-2", "fb", fbAccount, "fb:account:100002", rep),
		erasureRequest("er-3", "fb", fbAccount, "fb:account:100001", rep), // the same account's own: not taken
	} {
		if got, err := l.take(ctx, b); err != nil || got != "queued" {
			t.Fatalf("take = %q (%v)", got, err)
		}
	}
	for range 4 {
		pass(t, db, e)
	}
	check(t, db, 1,
		query{`SELECT count(*) FROM erasure_requests WHERE request_id = 'er-2' AND status = 'failed' AND refusal = 'replacement_taken'
			AND completed_at IS NOT NULL AND input = '{}'`, nil},
		query{`SELECT count(*) FROM comment_authors`, nil},
		query{`SELECT count(*) FROM suppression WHERE subject_key <> $1`, []any{hexKey(AuthorKey(key, rep))}})
	check(t, db, 2, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done' AND refusal IS NULL AND NOT held`, nil})
}

// What a request finds is noted when it is deleted, so a pass that failed
// after it and is tried again still knows; and an account known by a handle
// is found by the profile links of commenters.
func TestErasureNotesWhatItHeld(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	created := time.Now().UTC().Add(-time.Hour)
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(ctx, db, table, created); err != nil {
			t.Fatal(err)
		}
	}
	run(t, db,
		query{`INSERT INTO comment_authors (author_key, author_id, name, profile_url, first_seen_at, last_seen_at)
			VALUES ($1, '100001', 'A', NULL, now(), now()), ($2, '100002', 'B', 'https://www.facebook.com/The.Person', now(), now()),
				('\x03', '100003', 'C', 'https://www.facebook.com/the.person.too', now(), now() + interval '1 minute')`,
			[]any{AuthorKey(key, "100001"), AuthorKey(key, "100002")}},
		query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_key, author_id, text, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 2, 20, 7, 0, $2, '100002', 'my comment', '\x01', now(), now())`, []any{created, AuthorKey(key, "100002")}},
		// A profile picture is all fbs has of this one.
		query{`INSERT INTO media (media_id, owner_type, owner_id, fb_media_id, variant, kind, source_url, status)
			VALUES (gen_random_uuid(), 'page', 100004, '9', 'full', 'profile_pic', 'https://x.test/p', 'expired')`, nil},
		// A page's own handle counts before an old link of a commenter's.
		query{`INSERT INTO pages (page_id, name, vanity) VALUES (100006, 'P', 'The.Page')`, nil},
		query{`INSERT INTO comment_authors (author_key, author_id, name, profile_url, first_seen_at, last_seen_at)
			VALUES ('\x04', '100007', 'D', 'https://www.facebook.com/the.page', now(), now())`, nil},
		// And this one wrote a post elsewhere.
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, author_id, author_url, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, 5, 7, 'status', '100005', 'https://www.facebook.com/guest.author', '\x01', now(), now())`, []any{created}})
	l := &Lifecycle{DB: db, HMACKey: key, Mode: ModeApply}
	for id, native := range map[string]string{"profile": "100001", "handle": "the.person", "picture": "100004", "author": "guest.author", "nobody": "100009", "no-handle": "not.known", "page": "the.page"} {
		if got, err := l.take(ctx, erasureRequest("er-"+id, "fb", fbAccount, "fb:account:"+native, NewReplacement())); err != nil || got != "queued" {
			t.Fatalf("take = %q (%v)", got, err)
		}
	}
	rec := &recorder{fail: context.DeadlineExceeded}
	e := &Eraser{DB: db, Producer: prod, HMACKey: key, Mode: ModeApply, Republisher: rec}
	pass(t, db, e)
	check(t, db, 0, query{`SELECT count(*) FROM erasure_requests WHERE attempts <> 1 OR passes <> 0`, nil})
	rec.fail = nil
	pass(t, db, e)
	pass(t, db, e)
	check(t, db, 7, query{`SELECT count(*) FROM erasure_requests WHERE status = 'done'`, nil})
	check(t, db, 0,
		query{`SELECT count(*) FROM erasure_requests WHERE held <> (request_id IN ('er-profile', 'er-handle', 'er-picture', 'er-author', 'er-page'))`, nil},
		query{`SELECT count(*) FROM comments WHERE author_id = '100002'`, nil},
		query{`SELECT count(*) FROM posts WHERE author_id = '100005'`, nil},
		query{`SELECT count(*) FROM pages`, nil},
		query{`SELECT count(*) FROM comment_authors WHERE author_id NOT IN ('100003', '100007')`, nil})
	check(t, db, 2, query{`SELECT count(*) FROM comment_authors`, nil})
}
