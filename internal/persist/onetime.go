package persist

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
)

// OneTime repairs what was stored before each post had one time
// (store.PostTimes): a read with another creation_time made a second row of
// the post, and of the comments read with it. Everything moves to the time in
// post_index; of an item's rows one stays, with the earliest first_seen_at
// and the newest last_seen_at, and the others are deleted. It changes only
// fbs's database: nothing is published.
//
// Posts filed under their page's own number (notAccounts) are left alone:
// their rows are different posts.
type OneTime struct{ DB *pgxpool.Pool }

// TimeCounts is what is stored under another time than its post's. Counts
// only: which posts is confidential.
type TimeCounts struct {
	Posts         int64 `json:"posts"`          // the posts it is about
	PostRows      int64 `json:"post_rows"`      // post rows too many: deleted
	PostsAlone    int64 `json:"posts_alone"`    // a post's only row: moved
	CommentRows   int64 `json:"comment_rows"`   // comment rows too many: deleted
	CommentsAlone int64 `json:"comments_alone"` // a comment's only row: moved
	Refreshes     int64 `json:"refreshes"`      // entries of the refresh list: moved
	AccountPosts  int64 `json:"account_posts"`  // rows filed under their page's own number: left alone
	NotInIndex    int64 `json:"not_in_index"`   // posts with rows that post_index doesn't know: left alone
}

// Left reports whether anything is still to be repaired.
func (c TimeCounts) Left() bool {
	return c.PostRows+c.PostsAlone+c.CommentRows+c.CommentsAlone+c.Refreshes > 0
}

// splitPost is a post with rows under other times than its own.
type splitPost struct {
	time   time.Time // the one in post_index
	others map[time.Time]bool
}

func (p splitPost) wrong() []time.Time { return slices.Collect(maps.Keys(p.others)) }
func (p splitPost) all() []time.Time   { return append(p.wrong(), p.time) }

// Count counts what Apply would do. It only reads.
func (o OneTime) Count(ctx context.Context) (TimeCounts, error) {
	c, _, err := o.find(ctx)
	return c, err
}

// find looks for rows under another time than their post's, a partition at a
// time and without parallel workers, to stay light on a shared server.
func (o OneTime) find(ctx context.Context) (TimeCounts, map[int64]splitPost, error) {
	var c TimeCounts
	found := map[int64]splitPost{}
	err := pgx.BeginTxFunc(ctx, o.DB, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL max_parallel_workers_per_gather = 0`); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT p.oid::regclass::text FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhrelid
			WHERE i.inhparent IN ('posts'::regclass, 'comments'::regclass) ORDER BY 1`)
		if err != nil {
			return err
		}
		tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		unknown := map[int64]bool{}
		for _, table := range append(tables, "post_refresh") {
			rows, err := tx.Query(ctx, `SELECT t.post_id, t.post_created_at, i.post_created_at, coalesce(i.post_id = i.page_id, false)
				FROM (SELECT DISTINCT post_created_at, post_id FROM `+table+`) t LEFT JOIN post_index i ON i.post_id = t.post_id
				WHERE i.post_created_at IS DISTINCT FROM t.post_created_at OR i.post_id = i.page_id`)
			if err != nil {
				return err
			}
			var id int64
			var at time.Time
			var right *time.Time
			var account bool
			if _, err := pgx.ForEachRow(rows, []any{&id, &at, &right, &account}, func() error {
				switch {
				case right == nil:
					unknown[id] = true
					return nil
				case account:
					if strings.HasPrefix(table, "posts") {
						c.AccountPosts++
					}
					return nil
				}
				p, ok := found[id]
				if !ok {
					p = splitPost{time: *right, others: map[time.Time]bool{}}
					found[id] = p
				}
				p.others[at] = true
				return nil
			}); err != nil {
				return fmt.Errorf("%s: %w", table, err)
			}
		}
		for id, p := range found {
			var posts, comments, commentsAlone, refreshes int64
			var right bool
			if err := tx.QueryRow(ctx, `WITH c AS (
					SELECT count(*) AS n, bool_or(post_created_at = $3) AS at_right FROM comments
					WHERE post_id = $1 AND post_created_at = ANY($2) GROUP BY comment_id)
				SELECT (SELECT count(*) FROM posts WHERE post_id = $1 AND post_created_at = ANY($2)),
					EXISTS (SELECT FROM posts WHERE post_id = $1 AND post_created_at = $3),
					(SELECT coalesce(sum(n - 1), 0) FROM c), (SELECT count(*) FROM c WHERE NOT at_right),
					(SELECT count(*) FROM post_refresh WHERE post_id = $1 AND post_created_at <> $3)`, id, p.all(), p.time).
				Scan(&posts, &right, &comments, &commentsAlone, &refreshes); err != nil {
				return err
			}
			c.Posts++
			if posts > 0 {
				c.PostRows += posts - 1
				if !right {
					c.PostsAlone++
				}
			}
			c.CommentRows += comments
			c.CommentsAlone += commentsAlone
			c.Refreshes += refreshes
		}
		c.NotInIndex = int64(len(unknown))
		return nil
	})
	return c, found, err
}

// Apply moves everything to its post's one time and deletes the rows too
// many, each post in its own transaction: stopped, it goes on where it was
// when it is run again.
func (o OneTime) Apply(ctx context.Context) error {
	_, found, err := o.find(ctx)
	if err != nil {
		return err
	}
	for id, p := range found {
		for try := 1; ; try++ {
			if err = o.repair(ctx, id, p); err == nil {
				break
			}
			// The persister was storing the same item: with its row there,
			// the next try merges the two.
			var pgErr *pgconn.PgError
			if try == 3 || !errors.As(err, &pgErr) || pgErr.Code != "23505" && pgErr.Code != "40P01" {
				return err // without the post's ID
			}
		}
	}
	return nil
}

func (o OneTime) repair(ctx context.Context, id int64, p splitPost) error {
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(ctx, o.DB, table, p.time); err != nil {
			return err
		}
	}
	return pgx.BeginFunc(ctx, o.DB, func(tx pgx.Tx) error {
		// No erasure in between.
		if _, err := gdpr.Guard(ctx, tx, nil, nil); err != nil {
			return err
		}
		if err := oneCommentRow(ctx, tx, id, p); err != nil {
			return fmt.Errorf("comments: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE comments SET post_created_at = $3 WHERE post_id = $1 AND post_created_at = ANY($2)`, id, p.wrong(), p.time); err != nil {
			return fmt.Errorf("comments: %w", err)
		}
		if err := onePostRow(ctx, tx, id, p); err != nil {
			return fmt.Errorf("posts: %w", err)
		}
		_, err := tx.Exec(ctx, `UPDATE post_refresh SET post_created_at = $2 WHERE post_id = $1 AND post_created_at <> $2`, id, p.time)
		return err
	})
}

// itemRow is what decides which of an item's rows stays, and what the one
// that stays takes from the others.
type itemRow struct {
	At, First, Last time.Time
	Erased          bool
	Text            *string
	Edits           int
	Edited, Deleted *time.Time
}

// stays returns the row that stays: one of an erased author, whose name
// another still holds, else the one read last, whose content is the newest.
func stays(rows []itemRow, right time.Time) int {
	best := 0
	for i, r := range rows {
		b := rows[best]
		switch {
		case r.Erased != b.Erased:
			if r.Erased {
				best = i
			}
		case !r.Last.Equal(b.Last):
			if r.Last.After(b.Last) {
				best = i
			}
		case r.At.Equal(right):
			best = i
		}
	}
	return best
}

// merged is row k with what the item's rows know together. Text that differs
// between them is an edit neither row saw. It is deleted if no read returned
// it after the deletion.
func merged(rows []itemRow, k int) itemRow {
	m := rows[k]
	for i, r := range rows {
		if i == k {
			continue
		}
		if r.First.Before(m.First) {
			m.First = r.First
		}
		if r.Last.After(m.Last) {
			m.Last = r.Last
		}
		m.Edits = max(m.Edits, r.Edits)
		m.Edited, m.Deleted = later(m.Edited, r.Edited), later(m.Deleted, r.Deleted)
		if !rows[k].Erased && !r.Erased && !sameText(r.Text, rows[k].Text) {
			m.Edits = max(m.Edits, 1)
			if m.Edited == nil {
				m.Edited = &rows[k].First
			}
		}
	}
	if m.Deleted != nil && !m.Deleted.After(m.Last) {
		m.Deleted = nil
	}
	return m
}

func later(a, b *time.Time) *time.Time {
	if a == nil || b != nil && b.After(*a) {
		return b
	}
	return a
}

func sameText(a, b *string) bool { return a == b || a != nil && b != nil && *a == *b }

// oneCommentRow leaves one row of each comment that has several, under the
// post's time.
func oneCommentRow(ctx context.Context, tx pgx.Tx, post int64, p splitPost) error {
	rows, err := tx.Query(ctx, `SELECT comment_id FROM comments WHERE post_id = $1 AND post_created_at = ANY($2)
		GROUP BY comment_id HAVING count(*) > 1 ORDER BY comment_id`, post, p.all())
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return err
	}
	for _, id := range ids {
		rows, err := tx.Query(ctx, `SELECT post_created_at, first_seen_at, last_seen_at, redacted, author_id, text, edit_count, edited_at, deleted_at
			FROM comments WHERE post_id = $1 AND comment_id = $2 AND post_created_at = ANY($3) FOR UPDATE`, post, id, p.all())
		if err != nil {
			return err
		}
		var rs []itemRow
		var r itemRow
		var author *string
		if _, err := pgx.ForEachRow(rows, []any{&r.At, &r.First, &r.Last, &r.Erased, &author, &r.Text, &r.Edits, &r.Edited, &r.Deleted}, func() error {
			r.Erased = r.Erased || author != nil && gdpr.IsReplacement(*author)
			rs = append(rs, r)
			return nil
		}); err != nil {
			return err
		}
		k := stays(rs, p.time)
		m := merged(rs, k)
		if _, err := tx.Exec(ctx, `DELETE FROM comments WHERE post_id = $1 AND comment_id = $2 AND post_created_at = ANY($3) AND post_created_at <> $4`,
			post, id, p.all(), m.At); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE comments SET post_created_at = $4, first_seen_at = $5, last_seen_at = $6,
				edit_count = $7, edited_at = $8, deleted_at = $9::timestamptz, status = CASE WHEN $9::timestamptz IS NULL THEN 'visible' ELSE 'deleted' END
			WHERE post_id = $1 AND comment_id = $2 AND post_created_at = $3`, post, id, m.At, p.time, m.First, m.Last, m.Edits, m.Edited, m.Deleted); err != nil {
			return err
		}
	}
	return nil
}

// onePostRow leaves one row of the post, under its time, with the captions
// and the last coverage any of its rows held, and counts its comments again:
// each row's count left out what was under the other time.
func onePostRow(ctx context.Context, tx pgx.Tx, id int64, p splitPost) error {
	rows, err := tx.Query(ctx, `SELECT post_created_at, first_seen_at, last_seen_at, author_id FROM posts
		WHERE post_id = $1 AND post_created_at = ANY($2) FOR UPDATE`, id, p.all())
	if err != nil {
		return err
	}
	var rs []itemRow
	var r itemRow
	var author *string
	if _, err := pgx.ForEachRow(rows, []any{&r.At, &r.First, &r.Last, &author}, func() error {
		r.Erased = author != nil && gdpr.IsReplacement(*author)
		rs = append(rs, r)
		return nil
	}); err != nil || len(rs) == 0 {
		return err
	}
	k := stays(rs, p.time)
	m := merged(rs, k)
	for i, r := range rs {
		if i == k {
			continue
		}
		if _, err := tx.Exec(ctx, `WITH old AS (DELETE FROM posts WHERE post_created_at = $2 AND post_id = $1
				RETURNING captions, captions_state, comments_state, comments_synced_at)
			UPDATE posts p SET captions = coalesce(p.captions, old.captions), captions_state = coalesce(p.captions_state, old.captions_state),
				comments_state = CASE WHEN coalesce(old.comments_synced_at > p.comments_synced_at, p.comments_synced_at IS NULL) THEN old.comments_state ELSE p.comments_state END,
				comments_synced_at = GREATEST(p.comments_synced_at, old.comments_synced_at)
			FROM old WHERE p.post_created_at = $3 AND p.post_id = $1`, id, r.At, m.At); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE posts SET post_created_at = $3, first_seen_at = $4, last_seen_at = $5 WHERE post_id = $1 AND post_created_at = $2`,
		id, m.At, p.time, m.First, m.Last)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE posts p SET comments_collected = c.top, replies_collected = c.replies,
			completeness = CASE WHEN coalesce(p.comment_count_total, 0) = 0 THEN 1 ELSE least(1.0, (c.top + c.replies)::real / p.comment_count_total) END
		FROM (SELECT count(*) FILTER (WHERE depth = 0) AS top, count(*) FILTER (WHERE depth > 0) AS replies FROM comments
			WHERE post_created_at = $2 AND post_id = $1 AND status = 'visible') c
		WHERE p.post_created_at = $2 AND p.post_id = $1 AND p.comments_synced_at IS NOT NULL`, id, p.time)
	return err
}
