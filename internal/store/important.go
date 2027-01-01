package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// RowQuerier runs a query for one row: a pool or a transaction.
type RowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// LessImportant reports whether what is read of a page may be limited
// (crawler.less_important, scheduler.post_refresh.last_look). It may not
// while the page is marked important, while clients watch it, while its score
// tier is hot, and until it is first scored. Nor may a page's that isn't
// scheduled: whoever asked for it gets it whole.
//
// Which pages clients watch is confidential, so neither the answer nor the
// page may be logged.
func LessImportant(ctx context.Context, q RowQuerier, page int64) (less bool, err error) {
	err = q.QueryRow(ctx, `SELECT coalesce(bool_and(NOT important AND hot_since IS NULL AND score_tier <> 'hot'
			AND posts_per_day IS NOT NULL), false)
		FROM page_schedule WHERE page_id = $1`, page).Scan(&less)
	return less, err
}
