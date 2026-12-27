package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/ratelimit"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

const (
	update = registryv1.Action_ACTION_UPDATE
	hot    = registryv1.Tier_TIER_HOT
	normal = registryv1.Tier_TIER_UNSPECIFIED
)

func accountRequest(platform string, action registryv1.Action, tier registryv1.Tier, a *contentv1.AccountRef) []byte {
	b, err := proto.Marshal(&registryv1.AccountRequest{EventId: uuid.NewString(), RequestId: uuid.NewString(), Platform: platform,
		Account: a, Action: action, Tier: tier, RequestedBy: "test"})
	if err != nil {
		panic(err)
	}
	return b
}

func counterValue(c prometheus.Counter) float64 {
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		return -1
	}
	return m.GetCounter().GetValue()
}

// hotRefs lists the hot pages.
func hotRefs(t *testing.T, db *pgxpool.Pool) string {
	t.Helper()
	var refs string
	if err := db.QueryRow(context.Background(), `SELECT coalesce(string_agg(page_ref, ' ' ORDER BY page_ref), '') FROM page_schedule
		WHERE hot_since IS NOT NULL`).Scan(&refs); err != nil {
		t.Fatal(err)
	}
	return refs
}

// The platform's requests: a scheduled page becomes hot by its id, its
// username or its URL, whichever it is scheduled by, and goes back to
// normal; a repeat changes nothing, everything else is counted and passed
// over, and nothing is logged.
func TestAccountRequests(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)
	if _, err := db.Exec(ctx, `
		INSERT INTO pages (page_id, vanity) VALUES (1002, 'Brand.Two');
		INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, enabled) VALUES
			('id:1001', NULL, 10800, now() + interval '3 hours', true),
			('v:brand.two', 1002, 10800, now() + interval '10 minutes', true),
			('v:brand.three', NULL, 10800, now() + interval '3 hours', true),
			('v:moved.name', 1004, 10800, now() + interval '3 hours', true),
			('id:1005', 1005, 10800, now() + interval '3 hours', false),
			('v:brand.five', 1005, 10800, now() + interval '3 hours', true)`); err != nil {
		t.Fatal(err)
	}
	a := &AccountRequests{DB: db, Cfg: config.HotPages{Enabled: true, Interval: 45 * time.Minute, Max: 300}}
	take := func(value []byte, want string) {
		t.Helper()
		before := counterValue(metrics.AccountRequests.WithLabelValues(want))
		if err := a.Handle(ctx, &kgo.Record{Value: value}); err != nil {
			t.Fatal(err)
		}
		if counterValue(metrics.AccountRequests.WithLabelValues(want)) != before+1 {
			t.Errorf("not counted as %s", want)
		}
	}
	byID := func(id string) *contentv1.AccountRef {
		return &contentv1.AccountRef{Id: "fb:account:" + id, NativeId: id}
	}

	take(nil, "invalid")
	take([]byte{0xff, 0xff}, "invalid")
	take(accountRequest("fb", update, hot, nil), "invalid")
	take(accountRequest("fb", update, hot, &contentv1.AccountRef{DisplayName: "Brand"}), "invalid")
	take(accountRequest("ig", update, hot, byID("1001")), "other_platform")
	take(accountRequest("fb", registryv1.Action_ACTION_ADD, hot, byID("1001")), "other_action")
	take(accountRequest("fb", registryv1.Action_ACTION_PAUSE, hot, byID("1001")), "other_action")
	take(accountRequest("fb", update, hot, byID("999")), "unknown_page")
	// Another page has the name now.
	take(accountRequest("fb", update, hot, &contentv1.AccountRef{Id: "fb:account:999", Handle: "moved.name"}), "unknown_page")
	if got := hotRefs(t, db); got != "" {
		t.Fatalf("hot already: %s", got)
	}

	take(accountRequest("fb", update, hot, byID("1001")), "hot")
	take(accountRequest("fb", update, hot, &contentv1.AccountRef{Handle: "@Brand.Two"}), "hot")
	// Its id isn't known to the schedule before its first run.
	take(accountRequest("fb", update, hot, &contentv1.AccountRef{Id: "fb:account:1003", Url: "https://www.facebook.com/Brand.Three/"}), "hot")
	// Scheduled twice: only the entry in use.
	take(accountRequest("fb", update, hot, byID("1005")), "hot")
	const all = "id:1001 v:brand.five v:brand.three v:brand.two"
	if got := hotRefs(t, db); got != all {
		t.Fatalf("hot: %s, want %s", got, all)
	}
	// The next check comes forward to the hot interval, never back.
	rows := map[string][2]float64{"id:1001": {44, 46}, "v:brand.two": {9, 11}, "v:moved.name": {179, 181}}
	for ref, want := range rows {
		var min float64
		if err := db.QueryRow(ctx, `SELECT extract(epoch FROM next_run_at - now()) / 60 FROM page_schedule WHERE page_ref = $1`, ref).Scan(&min); err != nil ||
			min < want[0] || min > want[1] {
			t.Errorf("%s runs in %.0f min (%v), want %v", ref, min, err, want)
		}
	}

	snapshot := func() (s string) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT string_agg(s::text, E'\n' ORDER BY page_ref) FROM page_schedule s`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	was := snapshot()
	take(accountRequest("fb", update, hot, byID("1001")), "unchanged")
	take(accountRequest("fb", update, hot, byID("1002")), "unchanged")
	take(accountRequest("fb", update, hot, byID("1005")), "unchanged")
	take(accountRequest("fb", update, normal, byID("1004")), "unchanged")
	if now := snapshot(); now != was {
		t.Fatalf("a repeat changed the schedule:\n%s\nwas\n%s", now, was)
	}

	take(accountRequest("fb", update, normal, byID("1001")), "normal")
	take(accountRequest("fb", update, registryv1.Tier_TIER_WARM, byID("1002")), "normal")
	take(accountRequest("fb", update, normal, byID("1005")), "normal")
	if got := hotRefs(t, db); got != "v:brand.three" {
		t.Fatalf("hot: %s, want v:brand.three alone", got)
	}
	if logged.Len() > 0 {
		t.Fatalf("logged: %s", logged.String())
	}
}

// The cap holds however many requests come at once; a page over it keeps
// its schedule and gets its place once one is free.
func TestHotPagesCap(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at)
		SELECT 'id:' || n, n, 10800, now() + interval '3 hours' FROM generate_series(1001, 1008) n`); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	if h := cfg.Scheduler.HotPages; h.Enabled || h.Max != 300 || h.Interval != 45*time.Minute {
		t.Fatalf("defaults: %+v", h)
	}
	cfg.Scheduler.HotPages.Enabled, cfg.Scheduler.HotPages.Max = true, 3
	a := &AccountRequests{DB: db, Cfg: cfg.Scheduler.HotPages}
	ask := func(id int, tier registryv1.Tier) string {
		out, err := a.take(ctx, accountRequest("fb", update, tier, &contentv1.AccountRef{Id: fmt.Sprintf("fb:account:%d", id)}))
		if err != nil {
			t.Error(err)
		}
		return out
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := map[string][]int{}
	for id := 1001; id <= 1008; id++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out := ask(id, hot)
			mu.Lock()
			got[out] = append(got[out], id)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(got["hot"]) != 3 || len(got["full"]) != 5 {
		t.Fatalf("outcomes %v, want 3 hot and 5 full", got)
	}
	if err := (&Planner{DB: db, Cfg: cfg}).TierGauges(ctx); err != nil {
		t.Fatal(err)
	}
	if n, most := gaugeValue(metrics.HotPages), gaugeValue(metrics.HotPagesMax); n != 3 || most != 3 {
		t.Fatalf("gauges: %v of %v", n, most)
	}
	if out := ask(got["hot"][0], normal); out != "normal" {
		t.Fatal(out)
	}
	if out := ask(got["full"][0], hot); out != "hot" {
		t.Fatalf("a freed place: %s", out)
	}
}

// A hot page is checked every 45 minutes whatever its posting rate and the
// budget say, before the pages that are not hot; its job doesn't tell. Off,
// or back to normal, it has its usual schedule.
func TestHotPagesKeepTheirInterval(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	kcfg := kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()}
	prod, err := kafka.NewProducer(kcfg)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Scheduler.HotPages.Enabled = true
	p := &Planner{DB: db, Cfg: cfg, Dispatch: &dispatch.Dispatcher{DB: db, Jobs: jobs.New(testenv.Redis(t)), Producer: prod, BaseURL: "https://www.facebook.com", NewPosts: cfg.Crawler.NewPosts},
		Budget: func(context.Context) ratelimit.BudgetState {
			return ratelimit.BudgetState{Stretch: 2, StretchTiers: []string{"T4", ScoreDormant}}
		}}
	if _, err := db.Exec(ctx, `
		INSERT INTO page_schedule (page_ref, page_id, tier, score_tier, interval_seconds, next_run_at, consecutive_failures, hot_since) VALUES
			('id:1', 1, 'T4', 'dormant', 10800, now(), 0, now()),
			('id:2', 2, 'T4', 'dormant', 10800, now(), 1, now()),
			('id:3', 3, 'T4', 'dormant', 10800, now(), 2000, now()),
			('id:4', 4, 'T4', 'dormant', 10800, now() - interval '1 day', 0, NULL)`); err != nil {
		t.Fatal(err)
	}
	next := func(id int) (min float64) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT extract(epoch FROM next_run_at - now()) / 60 FROM page_schedule WHERE page_id = $1`, id).Scan(&min); err != nil {
			t.Fatal(err)
		}
		return min
	}
	near := func(id int, want float64) {
		t.Helper()
		if min := next(id); min < want*0.89 || min > want*1.11 {
			t.Errorf("page %d runs in %.0f min, want about %.0f", id, min, want)
		}
	}
	tick := func() {
		t.Helper()
		if err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Hot pages first, though the other is a day late.
	cfg.Scheduler.PlannerBatch = 3
	tick()
	near(1, 45)
	near(2, 90)  // one failed visit
	near(3, 180) // many: no longer than its usual interval
	if next(4) > 0 {
		t.Error("the page that is not hot was taken before a hot one")
	}
	tick()
	near(4, 360) // stretched

	// The tasks say hot, the jobs (which the API shows) don't.
	cl, err := kgo.NewClient(kgo.SeedBrokers(kcfg.Brokers...), kgo.ConsumeTopics(prod.Topic(topics.Task(taskv1.Kind_KIND_PAGE, taskv1.Lane_LANE_P1))),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	marked := map[int64]bool{}
	for deadline := time.Now().Add(20 * time.Second); len(marked) < 4 && time.Now().Before(deadline); {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		for _, r := range cl.PollFetches(pctx).Records() {
			var tk taskv1.Task
			if err := proto.Unmarshal(r.Value, &tk); err != nil {
				t.Fatal(err)
			}
			marked[tk.GetPage().GetPageId()] = tk.Hot
		}
		cancel()
	}
	if len(marked) != 4 || !marked[1] || !marked[2] || !marked[3] || marked[4] {
		t.Fatalf("tasks marked hot: %v", marked)
	}
	var id uuid.UUID
	if err := db.QueryRow(ctx, `SELECT last_job_id FROM page_schedule WHERE page_id = 1`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	j, err := p.Dispatch.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(j); strings.Contains(strings.ToLower(string(b)), "hot") {
		t.Fatalf("the job tells: %s", b)
	}

	// Its posting rate moves its tier underneath, not its interval.
	if err := (&Adaptive{DB: db, Cfg: cfg, Now: time.Now}).AfterJob(ctx, 1); err != nil {
		t.Fatal(err)
	}
	due := func() {
		t.Helper()
		if _, err := db.Exec(ctx, `UPDATE jobs SET status = 'completed'; UPDATE page_schedule SET next_run_at = now(), consecutive_failures = 0`); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Scheduler.PlannerBatch = 500
	due()
	tick()
	near(1, 45)
	// Off: the usual schedule, the budget's stretch included.
	cfg.Scheduler.HotPages.Enabled = false
	due()
	tick()
	near(1, 360)
	// On, and back to normal.
	cfg.Scheduler.HotPages.Enabled = true
	if out, err := (&AccountRequests{DB: db, Cfg: cfg.Scheduler.HotPages}).take(ctx, accountRequest("fb", update, normal,
		&contentv1.AccountRef{NativeId: "1"})); err != nil || out != "normal" {
		t.Fatal(out, err)
	}
	due()
	tick()
	near(1, 360)
	near(2, 45)
}

// A hot page is late when its check is over an hour overdue, counted from
// the last answer: its timeline read, though the job still waits for
// comments, or its last job that got one. A blocked check is none, though its
// job ends as partial like one that read most of the page.
func TestHotPagesLate(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Scheduler.HotPages.Enabled = true
	p := &Planner{DB: db, Cfg: cfg}
	const read = `{"pages_fetched": 1}`
	hot, scheduled, late := 0.0, 0.0, 0.0
	for i, c := range []struct {
		name     string
		hotSince int    // minutes ago
		checked  int    // minutes ago its last job ended (0: none)
		status   string // of that job
		counters string
		set      string // on the schedule entry
		late     bool
		timeline int // minutes ago it was last read (0: never)
	}{
		{"checked", 9999, 100, "completed", read, "", false, 0},
		{"overdue", 9999, 110, "completed", read, "", true, 0},
		{"partly read", 9999, 30, "partial", `{"posts": 4, "tasks_failed": 1}`, "", false, 0},
		{"blocked", 9999, 10, "partial", `{"blocked": 5, "tasks_failed": 1}`, "", true, 0},
		{"job lost", 9999, 10, "failed", `{}`, "", true, 0},
		{"still running", 9999, 0, "running", "", "", true, 0},
		{"no timeline", 9999, 10, "completed", `{"pages_no_feed": 1}`, "", false, 0},
		{"gone", 9999, 230, "failed", `{"pages_unavailable": 1}`, "", false, 0},
		{"gone and overdue", 9999, 250, "failed", `{"pages_unavailable": 1}`, "", true, 0},
		{"never checked", 9999, 0, "", "", "", true, 0},
		{"just made hot", 5, 600, "completed", read, "", false, 0},
		{"disabled", 9999, 600, "completed", read, "enabled = false", false, 0},
		{"resting", 9999, 600, "completed", read, "paused_until = now() + interval '1 hour'", false, 0},
		{"not hot", 9999, 600, "completed", read, "hot_since = NULL", false, 0},
		{"comments still wait", 9999, 0, "running", "", "", false, 100},
		{"comments still wait, overdue", 9999, 0, "running", "", "", true, 110},
		{"blocked since", 9999, 10, "partial", `{"blocked": 5, "tasks_failed": 1}`, "", true, 200},
		{"gone since", 9999, 230, "failed", `{"pages_unavailable": 1}`, "", false, 300},
		{"back again, overdue", 9999, 230, "failed", `{"pages_unavailable": 1}`, "", true, 110},
	} {
		if _, err := db.Exec(ctx, `INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, hot_since, created_at)
			VALUES ($1, $3, 10800, now(), now() - make_interval(mins => $2), now() - interval '30 days')`, c.name, c.hotSince, i+1); err != nil {
			t.Fatal(err)
		}
		if c.timeline > 0 {
			// The end of a later pass, blocked throughout, says nothing.
			if _, err := db.Exec(ctx, `INSERT INTO crawl_cursors (scope_type, scope_id, state, last_full_at, last_incremental_at, updated_at)
				VALUES ('page_timeline', $1, 'truncated', now() - interval '9 days', now() - make_interval(mins => $2), now())`, i+1, c.timeline); err != nil {
				t.Fatal(err)
			}
		}
		if c.status != "" {
			if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, page_ref, params, status, counters, created_at, finished_at)
				VALUES (gen_random_uuid(), 'scheduled', 2, 'incremental', $1, '{}', $2, nullif($3, '')::jsonb, now() - make_interval(mins => $4 + 2),
					CASE WHEN $4 > 0 THEN now() - make_interval(mins => $4) END)`, c.name, c.status, c.counters, c.checked); err != nil {
				t.Fatal(err)
			}
		}
		if c.set != "" {
			if _, err := db.Exec(ctx, `UPDATE page_schedule SET `+c.set+` WHERE page_ref = $1`, c.name); err != nil {
				t.Fatal(err)
			}
		}
		if c.name != "not hot" {
			hot++
			if c.set == "" {
				scheduled++
			}
		}
		if c.late {
			late++
		}
		if err := p.TierGauges(ctx); err != nil {
			t.Fatal(err)
		}
		if h, s, l := gaugeValue(metrics.HotPages), gaugeValue(metrics.HotPagesScheduled), gaugeValue(metrics.HotPagesLate); h != hot || s != scheduled || l != late {
			t.Fatalf("%s: %v hot, %v scheduled, %v late; want %v, %v, %v", c.name, h, s, l, hot, scheduled, late)
		}
	}
}

// The counts of a hot page's posts at 7 and at 30 days ride on one check a
// day at most, and only posts not read since they reached that age.
func TestLateCounts(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	kcfg := kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()}
	prod, err := kafka.NewProducer(kcfg)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Scheduler.HotPages.LateCounts {
		t.Fatal("on by default")
	}
	h := &cfg.Scheduler.HotPages
	h.Enabled, h.LateCounts = true, true
	p := &Planner{DB: db, Cfg: cfg, Dispatch: &dispatch.Dispatcher{DB: db, Jobs: jobs.New(testenv.Redis(t)), Producer: prod, BaseURL: "https://www.facebook.com", NewPosts: cfg.Crawler.NewPosts}}
	if _, err := store.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{MonthsBack: 3, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	for id, x := range map[int64]struct {
		age, read float64 // days: the post's age, and its age when it was last read
		status    string
	}{
		11: {6.9, 3, "visible"},    // not yet
		12: {7.1, 3, "visible"},    // due
		13: {8.9, 3, "visible"},    // due, missed yesterday
		14: {8, 7.2, "visible"},    // read
		15: {9.1, 3, "visible"},    // given up
		16: {8, 3, "deleted"},      // gone
		17: {15, 7.5, "visible"},   // between the two
		18: {30.5, 7.5, "visible"}, // due
		19: {31, 30.1, "visible"},  // read
		20: {32.1, 7.5, "visible"}, // given up
	} {
		for _, page := range []int64{1, 2} { // page 2 isn't hot
			exec(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, status, content_hash, first_seen_at, last_seen_at)
				VALUES (now() - make_interval(secs => $1), $2, $3, 'status', $4, '\x01', now() - make_interval(secs => $1), now() - make_interval(secs => $5))`,
				x.age*86400, id+100*page, page, x.status, (x.age-x.read)*86400)
		}
	}
	exec(`INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, hot_since) VALUES
		('id:1', 1, 10800, now(), now()), ('id:2', 2, 10800, now(), NULL)`)

	cl, err := kgo.NewClient(kgo.SeedBrokers(kcfg.Brokers...), kgo.ConsumeTopics(prod.Topic(topics.Task(taskv1.Kind_KIND_PAGE, taskv1.Lane_LANE_P1))),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	// tick runs both pages' checks and returns what each job's tasks read:
	// how many scan the timeline, and the scan for counts, if any.
	tick := func(when string, want ...int64) *taskv1.Task {
		t.Helper()
		exec(`UPDATE jobs SET status = 'completed'; UPDATE page_schedule SET next_run_at = now()`)
		if err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		tasks := 2
		if len(want) > 0 {
			tasks++
		}
		scans, counts := 0, (*taskv1.Task)(nil)
		for deadline := time.Now().Add(20 * time.Second); tasks > 0 && time.Now().Before(deadline); {
			pctx, cancel := context.WithTimeout(ctx, time.Second)
			for _, r := range cl.PollFetches(pctx).Records() {
				tk := &taskv1.Task{}
				if err := proto.Unmarshal(r.Value, tk); err != nil {
					t.Fatal(err)
				}
				tasks--
				if len(tk.GetPage().CountsOf) == 0 {
					scans++
					continue
				}
				counts = tk
			}
			cancel()
		}
		var got []int64
		if counts != nil {
			got = slices.Sorted(slices.Values(counts.GetPage().CountsOf))
		}
		if scans != 2 || !slices.Equal(got, want) {
			t.Errorf("%s: %d scans, counts of %v, want %v", when, scans, got, want)
		}
		return counts
	}
	before := counterValue(metrics.LateCounts.WithLabelValues("due"))
	tk := tick("first check", 112, 113, 118)
	if tk == nil {
		t.FailNow()
	}
	pg := tk.GetPage()
	if age := time.Since(pg.CountsFrom.AsTime()).Hours() / 24; pg.PageId != 1 || !tk.Hot || tk.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL || age < 30.4 || age > 30.6 {
		t.Errorf("the scan for counts: %v", tk)
	}
	if n := counterValue(metrics.LateCounts.WithLabelValues("due")) - before; n != 3 {
		t.Errorf("due: %v", n)
	}
	var id uuid.UUID
	if err := db.QueryRow(ctx, `SELECT last_job_id FROM page_schedule WHERE page_id = 1`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	j, err := p.Dispatch.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(j); strings.Contains(strings.ToLower(string(b)), "count") {
		t.Errorf("the job tells: %s", b)
	}

	tick("the next check")
	exec(`UPDATE page_schedule SET late_counts_at = now() - interval '23 hours'`)
	tick("23 hours later")
	// A day later: the ones read since are done, the others tried again.
	exec(`UPDATE page_schedule SET late_counts_at = now() - interval '23 hours 40 minutes'`)
	exec(`UPDATE posts SET last_seen_at = now() WHERE post_id IN (112, 118)`)
	h.LateCounts = false
	tick("switched off")
	h.LateCounts, h.Enabled = true, false
	tick("no hot pages")
	h.Enabled = true
	tick("a day later", 113)
}
