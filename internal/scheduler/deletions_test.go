package scheduler

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/persist"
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

// A read without a count is compared with the last one stored before it,
// without what was written since; where that isn't known for certain the post
// is skipped, since a new comment would hide one the read left out.
func TestDeletionCheckWithTheStoredCount(t *testing.T) {
	db := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	tr, marks := jobs.New(rdb), checkpoint.New(rdb)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := store.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 15, DaysAhead: 1})
	must(err)
	posted := time.Now().Add(-12 * 24 * time.Hour).UTC().Truncate(time.Second)
	began := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	counted := began.Add(-time.Hour)
	type counts map[time.Duration]int64 // by how long before the read
	const usual = time.Hour
	// Stored before the read: comments 0 to 3 and a reply under 0, all old.
	// The read returns what seen says.
	for i, c := range []struct {
		name    string
		counts  counts
		fresh   int           // comments written after the count, all returned
		reply   bool          // and a reply under comment 0
		lost    bool          // one of the fresh isn't stored
		at      time.Duration // comment 3 was written so long before the count
		seen    []int64       // old comments returned
		cut     bool          // a reply thread was cut short
		skips   bool          // the job doesn't read replies
		noMarks bool          // nothing tells whether one was
		want    string
		gone    []int64
	}{
		{name: "all there", counts: counts{usual: 5}, seen: []int64{0, 1, 2, 3}, want: checkDone},
		{name: "one gone before the count", counts: counts{usual: 4}, seen: []int64{0, 1, 2}, want: checkDone, gone: []int64{3}},
		{name: "one gone, others written since", counts: counts{usual: 4}, fresh: 2, reply: true, seen: []int64{0, 1, 2}, want: checkDone, gone: []int64{3}},
		{name: "one gone since the count", counts: counts{usual: 5}, seen: []int64{0, 1, 2}, want: checkPartial},
		{name: "a new comment makes up for one left out", counts: counts{usual: 5}, fresh: 1, seen: []int64{0, 1, 2}, want: checkPartial},
		{name: "a new reply does", counts: counts{usual: 5}, reply: true, seen: []int64{0, 1, 2}, want: checkPartial},
		{name: "a new comment that isn't stored does", counts: counts{usual: 5}, fresh: 1, lost: true, seen: []int64{0, 1, 2}, want: checkUnsure},
		{name: "a new reply might, a thread was cut short", counts: counts{usual: 4}, cut: true, seen: []int64{0, 1, 2}, want: checkUnsure},
		{name: "nothing tells whether one was", counts: counts{usual: 4}, noMarks: true, seen: []int64{0, 1, 2}, want: checkUnsure},
		{name: "the job leaves replies out", counts: counts{usual: 4}, skips: true, seen: []int64{0, 1, 2}, want: checkNoCount},
		{name: "one written just before the count", counts: counts{usual: 5}, at: 5 * time.Minute, seen: []int64{0, 1, 3}, want: checkUnsure},
		{name: "and long enough before it", counts: counts{usual: 4}, at: 11 * time.Minute, seen: []int64{0, 1, 3}, want: checkDone, gone: []int64{2}},
		{name: "more than counted", counts: counts{usual: 3}, seen: []int64{0, 1, 2}, want: checkOver},
		{name: "the last count is the one", counts: counts{30 * time.Hour: 9, usual: 4}, seen: []int64{0, 1, 2}, want: checkDone, gone: []int64{3}},
		{name: "a count from after the read began", counts: counts{-time.Minute: 4}, seen: []int64{0, 1, 2}, want: checkNoCount},
		{name: "a count that is too old", counts: counts{8 * 24 * time.Hour: 4}, seen: []int64{0, 1, 2}, want: checkNoCount},
		{name: "a count of none", counts: counts{usual: 0}, seen: []int64{0}, want: checkNoCount},
		{name: "never counted", seen: []int64{0, 1, 2}, want: checkNoCount},
	} {
		t.Run(c.name, func(t *testing.T) {
			post, job := int64(8301+i), "deletions-stored-"+time.Now().Format("150405.000000000")
			add := func(n int64, depth int, root int64, created time.Time) {
				t.Helper()
				_, err := db.Exec(ctx, `INSERT INTO comments (comment_id, post_id, post_created_at, page_id, depth, root_comment_id, created_at, content_hash, first_seen_at, last_seen_at)
					VALUES ($1, $2, $3, 4006, $4, $5, $6, '\x01', $7, $7)`, post*10+n, post, posted, depth, post*10+root, created, began.Add(-time.Hour))
				must(err)
			}
			for n := range int64(4) {
				at := posted.Add(time.Hour)
				if n == 3 && c.at > 0 {
					at = counted.Add(-c.at)
				}
				add(n, 0, n, at)
			}
			add(4, 1, 0, posted.Add(2*time.Hour))
			replies := int64(1)
			if c.reply {
				add(5, 1, 0, counted.Add(time.Minute))
				replies++
			}
			var seen []jobs.SeenComment
			for _, n := range c.seen {
				s := jobs.SeenComment{ID: post*10 + n}
				if n == 0 {
					s.Replies = replies
				}
				seen = append(seen, s)
			}
			for n := range int64(c.fresh) {
				seen = append(seen, jobs.SeenComment{ID: post*10 + 6 + n})
				if !c.lost {
					add(6+n, 0, 6+n, counted.Add(time.Minute))
				}
			}
			for before, n := range c.counts {
				_, err := db.Exec(ctx, `INSERT INTO post_metrics (post_id, captured_at, page_id, comment_count) VALUES ($1, $2, 4006, $3)`,
					post, began.Add(-before), n)
				must(err)
			}
			if c.cut {
				must(marks.MarkIncomplete(ctx, post))
			}
			reported := int64(0)
			if c.skips {
				reported = jobs.RepliesUnread
			}
			must(tr.BeginPass(ctx, job, "l", post, began))
			must(tr.AddSeen(ctx, job, post, seen))
			must(tr.EndPass(ctx, job, "l", post, posted, reported))
			passes, _, err := tr.Passes(ctx, job)
			must(err)
			if len(passes) != 1 {
				t.Fatalf("passes: %+v", passes)
			}
			f := &Finalizer{DB: db, Jobs: tr, Deletions: Deletions{Enabled: true}, Marks: marks}
			if c.noMarks {
				f.Marks = nil
			}
			before := counterValue(metrics.DeletionChecks.WithLabelValues(c.want))
			got, err := f.missing(ctx, job, passes[0])
			must(err)
			if counterValue(metrics.DeletionChecks.WithLabelValues(c.want)) != before+1 {
				t.Errorf("not counted as %s", c.want)
			}
			var gone []int64
			for _, d := range got {
				gone = append(gone, d.CommentId-post*10)
			}
			if !slices.Equal(gone, c.gone) {
				t.Errorf("found deleted: %v, want %v", gone, c.gone)
			}
		})
	}
}

// A post whose read gave another creation time than the one it is stored
// under (store.PostTimes): the check sees all its stored comments, its
// coverage is written, and the refresh list has the stored time.
func TestDeletionCheckOfAPostReadWithAnotherTime(t *testing.T) {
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
	stored := time.Now().Add(-8 * 24 * time.Hour).UTC().Truncate(time.Second)
	read := stored.Add(40 * time.Minute)
	began := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	const post = int64(8201)
	job := "deletions-time-" + time.Now().Format("150405.000000000")
	exec := func(q string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, q, args...)
		must(err)
	}
	// As the persister left it before each post had one time: a second row,
	// and half of the comments, under the read's.
	for i, at := range []time.Time{read, stored} {
		exec(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, comment_count_total, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, 4005, 'status', 4, '\x01', $3, $3)`, at, post, began.Add(-time.Hour))
		exec(`INSERT INTO comments (comment_id, post_id, post_created_at, page_id, depth, content_hash, first_seen_at, last_seen_at)
			SELECT $1::bigint + n, $2, $3, 4005, 0, '\x01', $4, $4 FROM generate_series(1, 2) n`, int64(100*(i+1)), post, at, began.Add(-time.Hour))
	}
	exec(`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES ($1, 4005, $2)`, post, stored)
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ('id:4005', 4005, 3600, now())`)

	// The read returned one comment of each half.
	must(tr.BeginPass(ctx, job, "l", post, began))
	must(tr.AddSeen(ctx, job, post, []jobs.SeenComment{{ID: 101}, {ID: 201}}))
	must(tr.EndPass(ctx, job, "l", post, read, 2))
	_, err = tr.SetPost(ctx, job, post, read.Unix(), 2, jobs.PostComplete)
	must(err)
	passes, _, err := tr.Passes(ctx, job)
	must(err)
	if len(passes) != 1 || !passes[0].PostCreated.Equal(read) {
		t.Fatalf("passes: %+v", passes)
	}
	f := &Finalizer{DB: db, Jobs: tr, Deletions: Deletions{Enabled: true}}
	missing := func() map[int64]bool {
		t.Helper()
		got, err := f.missing(ctx, job, passes[0])
		must(err)
		ids := map[int64]bool{}
		for _, c := range got {
			ids[c.CommentId] = true
			if !c.PostCreatedAt.AsTime().Equal(stored) {
				t.Errorf("comment %d: post time %v, want %v", c.CommentId, c.PostCreatedAt.AsTime(), stored)
			}
		}
		return ids
	}
	if got := missing(); len(got) != 1 || !got[202] {
		t.Errorf("before the repair: %v, want 202, the one missing under the stored time", got)
	}
	cfg, err := config.Load("")
	must(err)
	cfg.Scheduler.PostRefresh.Enabled = true
	must((&Adaptive{DB: db, Cfg: cfg, Now: time.Now}).AfterJob(ctx, 4005))
	var at time.Time
	must(db.QueryRow(ctx, `SELECT post_created_at FROM post_refresh WHERE post_id = $1`, post).Scan(&at))
	if !at.Equal(stored) {
		t.Errorf("the refresh list has %v, want %v", at, stored)
	}

	must(persist.OneTime{DB: db}.Apply(ctx))
	if got := missing(); len(got) != 2 || !got[102] || !got[202] {
		t.Errorf("after the repair: %v, want 102 and 202", got)
	}
	posts, err := tr.Posts(ctx, job)
	must(err)
	c, rows, err := f.coverage(ctx, posts, "p1")
	must(err)
	if len(rows) != 1 || rows[0].top != 4 || c.PostsComplete != 1 || c.CommentsCollected != 4 {
		t.Errorf("coverage: %+v, %+v; want the post with its 4 comments", c, rows)
	}
	var state string
	var n int
	must(db.QueryRow(ctx, `SELECT comments_state, comments_collected FROM posts WHERE post_id = $1`, post).Scan(&state, &n))
	if state != "complete" || n != 4 {
		t.Errorf("stored coverage: %s, %d", state, n)
	}
}
