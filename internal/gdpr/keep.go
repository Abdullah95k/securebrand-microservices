package gdpr

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
)

// A later reading never puts an erased author back (D-127): Facebook may
// give the same comment another author ID the next day, and its author may
// have changed their name and picture since, so nothing in the reading
// itself tells. What is stored under a replacement stays under it. The ID
// the reading came with is not erased for that: one wrong reading must not
// take a stranger's name off all they write.
//
// The items are looked up under the time their post is stored under
// (store.PostTimes), which the reading's own can differ from. That time is
// looked up apart (MATERIALIZED), and then each item by its key (OFFSET 0
// keeps the planner from joining whole tables), so that only the partition
// of its month is searched.

// stored narrows a query on the items in $1.. to those under a replacement;
// none is looked for while nothing is erased.
const stored = ` AND starts_with(author_id, '` + replacementPrefix + `') AND EXISTS (SELECT FROM suppression)`

// KeepComments puts the replacement a comment is stored under in place of
// the author it was read with.
func KeepComments(ctx context.Context, q Querier, cs ...*fbv1.Comment) error {
	var created []time.Time
	var posts, ids []int64
	byID := map[[2]int64]*fbv1.Comment{}
	for _, c := range cs {
		// A deletion says nothing of the author.
		if c.PostCreatedAt != nil && c.Status != fbv1.CommentStatus_COMMENT_STATUS_DELETED && !c.Redacted {
			created, posts, ids = append(created, c.PostCreatedAt.AsTime()), append(posts, c.PostId), append(ids, c.CommentId)
			byID[[2]int64{c.PostId, c.CommentId}] = c
		}
	}
	if len(ids) == 0 {
		return nil
	}
	rows, err := q.Query(ctx, `WITH k AS MATERIALIZED (
			SELECT coalesce(i.post_created_at, v.created) AS created, v.post, v.id
			FROM unnest($1::timestamptz[], $2::bigint[], $3::bigint[]) AS v(created, post, id) LEFT JOIN post_index i ON i.post_id = v.post)
		SELECT k.post, k.id, c.author_id, c.author_key FROM k, LATERAL (SELECT author_id, author_key FROM comments
			WHERE post_created_at = k.created AND post_id = k.post AND comment_id = k.id`+stored+` OFFSET 0) c`, created, posts, ids)
	if err != nil {
		return err
	}
	var post, id int64
	var rep string
	var key []byte
	_, err = pgx.ForEachRow(rows, []any{&post, &id, &rep, &key}, func() error {
		if c := byID[[2]int64{post, id}]; c != nil {
			ReplaceAuthor(c, rep)
			c.Author.AuthorKey = key
		}
		return nil
	})
	return err
}

// KeepPosts is KeepComments for the authors of posts.
func KeepPosts(ctx context.Context, q Querier, ps ...*fbv1.Post) error {
	var created []time.Time
	var ids []int64
	byID := map[int64]*fbv1.Post{}
	for _, p := range ps {
		if p.CreatedAt != nil {
			created, ids, byID[p.PostId] = append(created, p.CreatedAt.AsTime()), append(ids, p.PostId), p
		}
	}
	if len(ids) == 0 {
		return nil
	}
	rows, err := q.Query(ctx, `WITH k AS MATERIALIZED (
			SELECT coalesce(i.post_created_at, v.created) AS created, v.id
			FROM unnest($1::timestamptz[], $2::bigint[]) AS v(created, id) LEFT JOIN post_index i ON i.post_id = v.id)
		SELECT k.id, p.author_id FROM k, LATERAL (SELECT author_id FROM posts
			WHERE post_created_at = k.created AND post_id = k.id`+stored+` OFFSET 0) p`, created, ids)
	if err != nil {
		return err
	}
	var id int64
	var rep string
	_, err = pgx.ForEachRow(rows, []any{&id, &rep}, func() error {
		if p := byID[id]; p != nil {
			p.AuthorId, p.AuthorName, p.AuthorUrl = rep, "", ""
		}
		return nil
	})
	return err
}

// KeepComments is KeepComments on the database the set is read from; it
// asks nothing while nothing is erased.
func (s *Suppression) KeepComments(ctx context.Context, cs ...*fbv1.Comment) error {
	if s.Empty() || s.pool == nil {
		return nil
	}
	return KeepComments(ctx, s.pool, cs...)
}

// KeepPosts is KeepPosts on the database the set is read from.
func (s *Suppression) KeepPosts(ctx context.Context, ps ...*fbv1.Post) error {
	if s.Empty() || s.pool == nil {
		return nil
	}
	return KeepPosts(ctx, s.pool, ps...)
}
