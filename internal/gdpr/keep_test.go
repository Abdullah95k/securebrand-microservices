package gdpr

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// What is stored under a replacement stays under it, also when the reading
// gives the post another creation time than it is stored under, and when
// post_index doesn't know the post.
func TestKeptUnderTheStoredTime(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	const rep = replacementPrefix + "0000000000000000000000000000abcd"
	run(t, db,
		query{`INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('author', 'abcd', $1, -5)`, []any{rep}},
		query{`INSERT INTO posts (post_created_at, post_id, page_id, post_type, author_id, content_hash, first_seen_at, last_seen_at)
			SELECT $1, n, 7, 'status', CASE WHEN n < 3 THEN $2 ELSE 'a stranger' END, '\x01', $1, $1 FROM generate_series(1, 3) n`, []any{now, rep}},
		query{`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, author_id, author_key, content_hash, first_seen_at, last_seen_at)
			SELECT $1, n, n * 10, 7, 0, CASE WHEN n < 3 THEN $2 ELSE 'a stranger' END, '\x07', '\x01', $1, $1 FROM generate_series(1, 3) n`, []any{now, rep}},
		query{`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES (1, 7, $1), (3, 7, $1)`, []any{now}})
	sup := NewSuppression(db)
	if err := sup.Load(ctx); err != nil {
		t.Fatal(err)
	}
	other := timestamppb.New(now.Add(-26 * time.Hour))
	for id, c := range map[int64]struct {
		read *timestamppb.Timestamp
		want string
	}{1: {other, rep}, 2: {timestamppb.New(now), rep}, 3: {other, "new ID"}} {
		p := &fbv1.Post{PostId: id, PageId: 7, CreatedAt: c.read, AuthorId: "new ID", AuthorName: "Name"}
		m := &fbv1.Comment{CommentId: id * 10, PostId: id, PageId: 7, PostCreatedAt: c.read, Author: &fbv1.Author{Id: "new ID", Name: "Name"}}
		if err := sup.KeepPosts(ctx, p); err != nil {
			t.Fatal(err)
		}
		if err := sup.KeepComments(ctx, m); err != nil {
			t.Fatal(err)
		}
		if p.AuthorId != c.want || m.Author.Id != c.want || (c.want == rep) != (p.AuthorName == "" && m.Author.Name == "") {
			t.Errorf("post %d: by %q (%q), its comment by %q (%q); want %q", id, p.AuthorId, p.AuthorName, m.Author.Id, m.Author.Name, c.want)
		}
		if !p.CreatedAt.AsTime().Equal(c.read.AsTime()) {
			t.Errorf("post %d: its time changed", id)
		}
	}
}
