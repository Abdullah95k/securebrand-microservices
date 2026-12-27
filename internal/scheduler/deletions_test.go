package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func TestDeletionVerdict(t *testing.T) {
	for _, c := range []struct {
		covered, reported int64
		slack             float64
		want              string
	}{
		{100, 100, 0, checkDone},
		{99, 100, 0, checkPartial},
		{101, 100, 0, checkOver},
		{98, 100, 0.02, checkDone},
		{102, 100, 0.02, checkDone},
		{97, 100, 0.02, checkPartial},
		{103, 100, 0.02, checkOver},
		{0, 0, 0, checkNoCount},
		{5, 0, 0.5, checkNoCount},
	} {
		if got := (Deletions{CountSlack: c.slack}).verdict(c.covered, c.reported); got != c.want {
			t.Errorf("%d of %d, slack %v: %s, want %s", c.covered, c.reported, c.slack, got, c.want)
		}
	}
}

// histogram returns how many values h took and their sum.
func histogram(t *testing.T, h *prometheus.HistogramVec, label string) (uint64, float64) {
	t.Helper()
	var m dto.Metric
	if err := h.WithLabelValues(label).(prometheus.Histogram).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
}

// A read that doesn't add up to Facebook's count marks nothing, and the
// figures tell why: a complete list with a count that is off (every stored
// comment came back), or a partial list (some didn't).
func TestDeletionCheckTellsListsFromCounts(t *testing.T) {
	db := testenv.Postgres(t)
	tr := jobs.New(testenv.Redis(t))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := store.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1})
	must(err)
	posted := time.Now().Add(-8 * 24 * time.Hour).UTC().Truncate(time.Second)
	began := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	const stored = 4 // top-level comments stored before the read, IDs post*10+0..3, one reply under the first
	for i, c := range []struct {
		name     string
		returned int // how many of the stored ones the read returned
		fresh    int // and new ones
		replies  int64
		reported int64
		want     string
		deleted  int // comments and replies found deleted
		off      float64
	}{
		{"all there, the count agrees", 4, 1, 1, 6, checkDone, 0, 0},
		{"one gone, the count agrees", 3, 0, 1, 4, checkDone, 1, 0.25},
		{"all there, the count is higher", 4, 0, 1, 7, checkPartial, 0, 0},
		{"half the list, the full count", 2, 0, 1, 5, checkPartial, 0, 0.5},
		{"all there, the count leaves replies out", 4, 0, 1, 4, checkOver, 0, 0},
		{"no count", 3, 0, 1, 0, checkNoCount, 0, 0.25},
	} {
		t.Run(c.name, func(t *testing.T) {
			post, job := int64(8101+i), "deletions-"+c.want+"-"+time.Now().Format("150405.000000000")
			for n := range stored + 1 {
				id, depth, root := post*10+int64(n), 0, post*10+int64(n)
				if n == stored { // the reply, under the comment returned last
					depth, root = 1, post*10+stored-1
				}
				_, err := db.Exec(ctx, `INSERT INTO comments (comment_id, post_id, post_created_at, page_id, depth, root_comment_id, content_hash, first_seen_at, last_seen_at)
					VALUES ($1, $2, $3, 4005, $4, $5, '\x01', $6, $6)`, id, post, posted, depth, root, began.Add(-time.Hour))
				must(err)
			}
			// Stored while the read went on: not its to judge.
			_, err := db.Exec(ctx, `INSERT INTO comments (comment_id, post_id, post_created_at, page_id, depth, content_hash, first_seen_at, last_seen_at)
				VALUES ($1, $2, $3, 4005, 0, '\x01', $4, $4)`, post*10+9, post, posted, began.Add(time.Minute))
			must(err)

			must(tr.BeginPass(ctx, job, "l", post, began))
			var seen []jobs.SeenComment
			for n := range c.returned {
				seen = append(seen, jobs.SeenComment{ID: post*10 + int64(n)})
			}
			for n := range c.fresh {
				seen = append(seen, jobs.SeenComment{ID: post*10 + 7 + int64(n)})
			}
			seen[0].Replies = c.replies
			must(tr.AddSeen(ctx, job, post, seen))
			must(tr.EndPass(ctx, job, "l", post, posted, c.reported))
			passes, _, err := tr.Passes(ctx, job)
			must(err)
			if len(passes) != 1 {
				t.Fatalf("passes: %+v", passes)
			}

			nAll, sumAll := histogram(t, metrics.DeletionCheckRatio, "all")
			nTop, sumTop := histogram(t, metrics.DeletionCheckRatio, "top")
			nOff, sumOff := histogram(t, metrics.DeletionCheckUnreturned, c.want)
			f := &Finalizer{DB: db, Jobs: tr, Deletions: Deletions{Enabled: true}}
			got, err := f.missing(ctx, job, passes[0])
			must(err)
			want := c.deleted
			if want > 0 {
				want++ // with its reply
			}
			if len(got) != want {
				t.Errorf("%d comments found deleted, want %d", len(got), want)
			}
			near := func(name string, n uint64, value float64, wantN uint64, want float64) {
				t.Helper()
				if n != wantN || math.Abs(value-want) > 1e-9 {
					t.Errorf("%s: %d values, %v; want %d, %v", name, n, value, wantN, want)
				}
			}
			n, sum := histogram(t, metrics.DeletionCheckUnreturned, c.want)
			near("share not returned", n-nOff, sum-sumOff, 1, c.off)
			n, sum = histogram(t, metrics.DeletionCheckRatio, "all")
			n2, sum2 := histogram(t, metrics.DeletionCheckRatio, "top")
			if c.reported == 0 {
				near("ratio, all", n-nAll, sum-sumAll, 0, 0)
				near("ratio, top", n2-nTop, sum2-sumTop, 0, 0)
				return
			}
			top := float64(c.returned + c.fresh)
			near("ratio, all", n-nAll, sum-sumAll, 1, (top+float64(c.replies))/float64(c.reported))
			near("ratio, top", n2-nTop, sum2-sumTop, 1, top/float64(c.reported))
		})
	}
}
