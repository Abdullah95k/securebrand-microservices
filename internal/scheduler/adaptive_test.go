package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"
	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func testScheduler(t *testing.T) config.Scheduler {
	t.Helper()
	c, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	return c.Scheduler
}

func TestTierFor(t *testing.T) {
	sc := testScheduler(t)
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	recent := now.Add(-time.Hour)
	for _, tc := range []struct {
		rate     float64
		last     *time.Time
		tier     string
		interval time.Duration
	}{
		// Every tier crawls for new posts every 3h; the tier still picks
		// the comment refreshes and what a budget slows first.
		{25, &recent, "T0", 3 * time.Hour},
		{10, &recent, "T0", 3 * time.Hour},
		{3, &recent, "T1", 3 * time.Hour},
		{0.2, &recent, "T2", 3 * time.Hour},
		{0.05, &recent, "T3", 3 * time.Hour},
		{0, nil, "T4", 3 * time.Hour},
	} {
		tier, iv := TierFor(sc, tc.rate, tc.last, now)
		if tier != tc.tier || iv != tc.interval {
			t.Errorf("rate %v: got %s %v, want %s %v", tc.rate, tier, iv, tc.tier, tc.interval)
		}
	}
	old := now.Add(-91 * 24 * time.Hour)
	if tier, _ := TierFor(sc, 0, &old, now); tier != "T4" {
		t.Fatalf("no post for 91 days is dormant, got %s", tier)
	}
}

func TestPostingRate(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	window := 14 * 24 * time.Hour
	long := now.Add(-100 * 24 * time.Hour)
	short := now.Add(-7 * 24 * time.Hour)
	tiny := now.Add(-time.Hour)
	if r := PostingRate(14, &long, window, now); r != 1 {
		t.Fatalf("14 posts in 14 days: %v", r)
	}
	if r := PostingRate(14, &short, window, now); r != 2 {
		t.Fatalf("history of 7 days: %v", r)
	}
	if r := PostingRate(3, &tiny, window, now); r != 3 {
		t.Fatalf("a span under a day counts as a day: %v", r)
	}
	if r := PostingRate(0, nil, window, now); r != 0 {
		t.Fatal(r)
	}
}

func ptr[T any](v T) *T { return &v }

func TestPlanRefresh(t *testing.T) {
	pr := testScheduler(t).PostRefresh
	pr.MinInterval = 0 // as for a hot page
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	newest := now.Add(-2 * time.Hour)
	at := func(age time.Duration) time.Time { return now.Add(-age) }
	day := 24 * time.Hour
	base := func(age time.Duration) dueRefresh {
		return dueRefresh{postID: 1, pageID: 2, created: at(age), collected: ptr(int64(5)), total: ptr(int64(7)),
			feedbackID: ptr("ZmVlZGJhY2s6MQ=="), newestComment: &newest}
	}

	// A 3-day-old post: incremental from the stored watermark, next in 24h.
	act, root, next, unchanged, _ := plan(pr, "T1", base(3*day), now)
	if act != actRun || root.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || next != now.Add(day) || unchanged != 0 ||
		!root.Scope.CommentsWatermark.AsTime().Equal(newest) || root.Scope.ReportedCommentCount != 7 {
		t.Fatalf("3d: %v %+v %v", act, root, next)
	}
	// Seen equals the last reported total, so the post stage does not take
	// replies (total 7 vs 5 top-level stored) for growth and recrawl.
	if root.Scope.CommentsSeen != root.Scope.ReportedCommentCount {
		t.Fatalf("seen %d, reported %d", root.Scope.CommentsSeen, root.Scope.ReportedCommentCount)
	}

	// Nothing stored yet: read it all.
	d := base(3 * day)
	d.newestComment = nil
	if _, root, _, _, _ := plan(pr, "T1", d, now); root.Mode != fbv1.CrawlMode_CRAWL_MODE_FULL || root.Scope.CommentsWatermark != nil {
		t.Fatalf("no watermark: %+v", root)
	}

	// Two refreshes in a row found nothing: the interval doubles twice.
	d = base(3 * day)
	d.refreshes, d.unchanged, d.lastCount, d.read = 2, 1, ptr(int64(5)), true
	if _, _, next, unchanged, _ := plan(pr, "T1", d, now); unchanged != 2 || next != now.Add(4*day) {
		t.Fatalf("backoff: unchanged=%d next=%v", unchanged, next.Sub(now))
	}
	// ...capped at 2^max_backoff, and reset when comments arrive.
	d.unchanged = 9
	if _, _, next, _, _ := plan(pr, "T1", d, now); next != now.Add(8*day) {
		t.Fatalf("backoff cap: %v", next.Sub(now))
	}
	d.lastCount = ptr(int64(3))
	if _, _, next, unchanged, _ := plan(pr, "T1", d, now); unchanged != 0 || next != now.Add(day) {
		t.Fatalf("reset: %d %v", unchanged, next.Sub(now))
	}
	// A refresh that never read the post (it waits in a backlog, or was lost
	// there) didn't find nothing: the interval stays.
	for _, last := range []int64{5, 3} {
		d.unchanged, d.lastCount, d.read = 1, &last, false
		if _, _, next, unchanged, _ := plan(pr, "T1", d, now); unchanged != 1 || next != now.Add(2*day) {
			t.Fatalf("not read since: %d %v", unchanged, next.Sub(now))
		}
	}

	// 7 days with enough comments: one full recrawl, then the 72h window.
	d = base(7*day + time.Hour)
	d.collected = ptr(int64(40))
	act, root, next, _, recrawls := plan(pr, "T1", d, now)
	if act != actRun || root.Mode != fbv1.CrawlMode_CRAWL_MODE_RECRAWL || recrawls != 1 || next != now.Add(3*day) {
		t.Fatalf("7d recrawl: %v %v recrawls=%d next=%v", act, root.Mode, recrawls, next.Sub(now))
	}
	// A quiet post at 7 days is not recrawled.
	d = base(7*day + time.Hour)
	if _, root, _, _, recrawls := plan(pr, "T1", d, now); root.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || recrawls != 1 {
		t.Fatalf("quiet 7d: %v %d", root.Mode, recrawls)
	}

	// 20 days on a T2 page: outside its windows, but a busy post waits for
	// its 30-day recrawl.
	d = base(20 * day)
	d.collected, d.recrawls = ptr(int64(40)), 1
	act, _, next, _, _ = plan(pr, "T2", d, now)
	if act != actPostpone || next != d.created.Add(30*day) {
		t.Fatalf("T2 20d: %v %v", act, next)
	}
	// The same post on a T1 page is refreshed weekly.
	if act, root, next, _, _ := plan(pr, "T1", d, now); act != actRun || root.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || next != now.Add(7*day) {
		t.Fatalf("T1 20d: %v %v %v", act, root.Mode, next.Sub(now))
	}
	// A quiet one is dropped.
	d.collected = ptr(int64(2))
	if act, _, _, _, _ := plan(pr, "T2", d, now); act != actDrop {
		t.Fatalf("quiet T2 20d: %v", act)
	}

	// 30 days: the last recrawl, then nothing.
	d = base(30*day + time.Hour)
	d.collected, d.recrawls = ptr(int64(40)), 1
	act, root, _, _, recrawls = plan(pr, "T1", d, now)
	if act != actRun || root.Mode != fbv1.CrawlMode_CRAWL_MODE_RECRAWL || recrawls != 2 {
		t.Fatalf("30d: %v %v %d", act, root.Mode, recrawls)
	}
	d.recrawls = 2
	if act, _, _, _, _ := plan(pr, "T1", d, now); act != actDrop {
		t.Fatalf("after the last recrawl: %v", act)
	}
}

// Posts of pages no client watches are read again every 72 hours at most,
// also those whose refresh was planned with the shorter interval. The whole
// reads at 7 and 30 days come when they are due.
func TestPlanRefreshMinInterval(t *testing.T) {
	pr := testScheduler(t).PostRefresh
	if pr.MinInterval != 72*time.Hour {
		t.Fatalf("min_interval %v", pr.MinInterval)
	}
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	const day = 24 * time.Hour
	for _, c := range []struct {
		name         string
		age          time.Duration
		last         time.Duration // since its last refresh, 0 = none yet
		unchanged    int           // refreshes that found nothing, with this one
		comments     int64
		recrawls     int
		act          action
		next         time.Duration
		recrawlsNext int
	}{
		{name: "its first", age: 3 * day, next: 3 * day},
		{name: "72 hours after its last", age: 5 * day, last: 3 * day, next: 3 * day},
		{name: "quiet once", age: 5 * day, last: 3 * day, unchanged: 1, next: 3 * day},
		{name: "quiet twice", age: 5 * day, last: 3 * day, unchanged: 2, next: 4 * day},
		{name: "quiet for long", age: 6 * day, last: 3 * day, unchanged: 5, next: 8 * day},
		{name: "planned a day after its last", age: 4 * day, last: day, act: actPostpone, next: 2 * day},
		{name: "planned a day after its last, busy, almost a week old", age: 6 * day, last: day, comments: 40, act: actPostpone, next: day},
		{name: "a busy post's whole read, a day after its last", age: 7*day + time.Hour, last: day, comments: 40, next: 3 * day, recrawlsNext: 1},
		{name: "the second week", age: 10 * day, last: 3 * day, recrawls: 1, next: 3 * day, recrawlsNext: 1},
		{name: "the third", age: 20 * day, last: 7 * day, recrawls: 1, next: 7 * day, recrawlsNext: 1},
	} {
		d := dueRefresh{postID: 1, pageID: 2, created: now.Add(-c.age), collected: ptr(c.comments), recrawls: c.recrawls}
		if c.last > 0 {
			d.last, d.refreshes = ptr(now.Add(-c.last)), 1
		}
		if c.unchanged > 0 {
			d.unchanged, d.read, d.lastCount = c.unchanged-1, true, ptr(c.comments)
		}
		act, _, next, _, recrawls := plan(pr, "T1", d, now)
		if act != c.act || !next.Equal(now.Add(c.next)) {
			t.Errorf("%s: %v, next in %v; want %v, in %v", c.name, act, next.Sub(now), c.act, c.next)
		}
		if act == actRun && recrawls != c.recrawlsNext {
			t.Errorf("%s: %d whole reads, want %d", c.name, recrawls, c.recrawlsNext)
		}
	}
}

// A hot page's posts keep to the 24 hours, also from when it becomes hot.
func TestRefreshOfHotPages(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	cfg := &config.Config{Scheduler: testScheduler(t)}
	now := time.Now()
	a := &Adaptive{DB: db, Cfg: cfg}
	const young, older = 11, 12
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO pages (page_id, vanity) VALUES (1001, 'brand')`)
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at) VALUES ('id:1001', 1001, 10800, now())`)
	for id, age := range map[int64]time.Duration{young: 80 * time.Hour, older: 10 * 24 * time.Hour} {
		at := now.Add(-age)
		if err := store.EnsurePartitionFor(ctx, db, "posts", at); err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, content_hash, first_seen_at, last_seen_at, comments_collected)
			VALUES ($1, $2, 1001, 'status', 'text', '\x01', $1, $1, 3)`, at, id)
		exec(`INSERT INTO post_refresh (post_id, page_id, post_created_at, next_refresh_at) VALUES ($1, 1001, $2, now())`, id, at)
	}
	due := func(hot bool, want int) {
		t.Helper()
		roots, commit, err := a.DueRefreshes(ctx, 1001, "T1", hot)
		if err != nil {
			t.Fatal(err)
		}
		if err := commit(ctx); err != nil {
			t.Fatal(err)
		}
		if len(roots) != want {
			t.Errorf("hot %v: %d posts are read again, want %d", hot, len(roots), want)
		}
	}
	next := func(when string, id int64, want time.Duration) {
		t.Helper()
		var h float64
		if err := db.QueryRow(ctx, `SELECT extract(epoch FROM next_refresh_at - now())::float8 / 3600 FROM post_refresh WHERE post_id = $1`, id).Scan(&h); err != nil {
			t.Fatal(err)
		}
		if h < want.Hours()-0.1 || h > want.Hours()+0.1 {
			t.Errorf("%s: post %d is read again in %.1f h, want %v", when, id, h, want)
		}
	}
	due(false, 2)
	next("not hot", young, 72*time.Hour)
	next("not hot", older, 72*time.Hour)
	h := &AccountRequests{DB: db, Cfg: config.HotPages{Enabled: true, Interval: 45 * time.Minute, Max: 300}, Refresh: cfg.Scheduler.PostRefresh}
	ask := func(tier registryv1.Tier) {
		t.Helper()
		if err := h.Handle(ctx, &kgo.Record{Value: accountRequest("fb", update, tier, &contentv1.AccountRef{Id: "fb:account:1001", NativeId: "1001"})}); err != nil {
			t.Fatal(err)
		}
	}
	ask(hot)
	next("it became hot", young, 24*time.Hour)
	next("it became hot", older, 72*time.Hour)
	exec(`UPDATE post_refresh SET next_refresh_at = now() + interval '48 hours' WHERE post_id = $1`, young)
	ask(hot) // it is already: the plan stands
	next("still hot", young, 48*time.Hour)
	exec(`UPDATE post_refresh SET next_refresh_at = now(), last_refresh_at = now() - interval '24 hours'`)
	due(true, 2)
	next("hot", young, 24*time.Hour)
	// No longer hot: what was planned waits out the longer interval.
	ask(normal)
	exec(`UPDATE post_refresh SET next_refresh_at = now(), last_refresh_at = now() - interval '24 hours'`)
	due(false, 0)
	next("no longer hot", young, 48*time.Hour)
}
