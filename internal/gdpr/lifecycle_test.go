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

func erasureRecord(platform string, st lifecyclev1.SubjectType, subject, rep string) []byte {
	b, err := proto.Marshal(&lifecyclev1.Erasure{EventId: uuid.NewString(), RequestId: uuid.NewString(), Platform: platform,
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
	take(l, byNumber, "queued")
	take(l, erasureRecord("fb", account, "fb:account:100001", rep), "replay")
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
