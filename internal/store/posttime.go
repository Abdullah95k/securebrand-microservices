package store

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// Facebook doesn't give a post the same creation_time in every read: two
// reads of one post can be seconds or days apart. The keys of posts and
// comments begin with that time, so a read stored under its own would be a
// second row that ON CONFLICT never sees. A post therefore has one time, the
// one in post_index: the first it was stored with. Whatever is written or
// looked up by a post's time takes it from there, not from the read.

// Querier runs a query: a pool or a transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// PostTimes returns the time each of the posts is stored under; one not
// stored yet is left out.
func PostTimes(ctx context.Context, q Querier, ids []int64) (map[int64]time.Time, error) {
	out := make(map[int64]time.Time, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := q.Query(ctx, `SELECT post_id, post_created_at FROM post_index WHERE post_id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	var id int64
	var t time.Time
	_, err = pgx.ForEachRow(rows, []any{&id, &t}, func() error {
		out[id] = t
		return nil
	})
	return out, err
}

// PostTime is a post as a read gives it.
type PostTime struct {
	PostID, PageID int64
	Created        time.Time
}

// ClaimPostTimes registers posts not stored yet under their read's time, and
// returns the time each is to be stored under: another writer may have been
// first with another one. It waits for a writer that is registering the same
// post. The posts are registered in the order of their IDs, so two writers
// never wait for each other.
func ClaimPostTimes(ctx context.Context, tx pgx.Tx, ps []PostTime) (map[int64]time.Time, error) {
	if len(ps) == 0 {
		return nil, nil
	}
	ps = slices.Clone(ps)
	slices.SortStableFunc(ps, func(a, b PostTime) int { return cmp.Compare(a.PostID, b.PostID) })
	ps = slices.CompactFunc(ps, func(a, b PostTime) bool { return a.PostID == b.PostID })
	ids, pages, created := make([]int64, len(ps)), make([]int64, len(ps)), make([]time.Time, len(ps))
	for i, p := range ps {
		ids[i], pages[i], created[i] = p.PostID, p.PageID, p.Created
	}
	if _, err := tx.Exec(ctx, `INSERT INTO post_index (post_id, page_id, post_created_at)
		SELECT v.id, v.page, v.created FROM unnest($1::bigint[], $2::bigint[], $3::timestamptz[]) WITH ORDINALITY AS v(id, page, created, n)
		ORDER BY v.n ON CONFLICT (post_id) DO NOTHING`, ids, pages, created); err != nil {
		return nil, err
	}
	return PostTimes(ctx, tx, ids)
}
