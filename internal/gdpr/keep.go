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
	rows, err := q.Query(ctx, `SELECT post_id, comment_id, author_id, author_key FROM comments
		WHERE (post_created_at, post_id, comment_id) IN (SELECT * FROM unnest($1::timestamptz[], $2::bigint[], $3::bigint[]))`+stored,
		created, posts, ids)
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
	rows, err := q.Query(ctx, `SELECT post_id, author_id FROM posts
		WHERE (post_created_at, post_id) IN (SELECT * FROM unnest($1::timestamptz[], $2::bigint[]))`+stored, created, ids)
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
