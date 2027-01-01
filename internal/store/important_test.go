package store_test

import (
	"context"
	"testing"

	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// A page is less important only when every entry of it says so: one that is
// marked, watched or hot, one never scored and one not scheduled keep
// everything.
func TestLessImportant(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	for i, c := range []struct {
		name string
		rows []string // important, hot_since, score_tier, posts_per_day
		less bool
	}{
		{"scored, nothing else", []string{"false, NULL, 'warm', 0.5"}, true},
		{"long tail", []string{"false, NULL, 'long_tail', 0"}, true},
		{"marked", []string{"true, NULL, 'warm', 0.5"}, false},
		{"watched", []string{"false, now(), 'warm', 0.5"}, false},
		{"score tier hot", []string{"false, NULL, 'hot', 4"}, false},
		{"never scored", []string{"false, NULL, 'warm', NULL"}, false},
		{"marked under its other name", []string{"false, NULL, 'warm', 0.5", "true, NULL, 'warm', 0.5"}, false},
		{"not scheduled", nil, false},
	} {
		page := int64(1000 + i)
		for j, r := range c.rows {
			if _, err := db.Exec(ctx, `INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, important, hot_since, score_tier, posts_per_day)
				VALUES ('v:p' || $1::bigint || '-' || $2::int, $1, 10800, now(), `+r+`)`, page, j); err != nil {
				t.Fatal(err)
			}
		}
		if less, err := store.LessImportant(ctx, db, page); err != nil || less != c.less {
			t.Errorf("%s: less important %v (%v), want %v", c.name, less, err, c.less)
		}
	}
}
