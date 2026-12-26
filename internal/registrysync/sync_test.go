package registrysync_test

import (
	"context"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/app"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/browser"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/registry"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/registrysync"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

type fixture struct {
	t     *testing.T
	s     *registrysync.Sync
	reg   *registry.DB
	fake  *fakefb.Server
	world *fakefb.World
	seed  registry.Seed
	cfg   *config.Config
}

func start(t *testing.T, faults fakefb.Faults, tweak func(*config.Config)) *fixture {
	t.Helper()
	db := testenv.Postgres(t)
	ctx := context.Background()
	seedBytes, _ := configs.FS.ReadFile("queries.seed.yaml")
	seed, err := registry.ParseSeed(seedBytes)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.ApplySeed(ctx, db, seed); err != nil {
		t.Fatal(err)
	}
	docs := map[string][]string{}
	for _, q := range seed.Queries {
		if len(docs[q.FriendlyName]) == 0 {
			docs[q.FriendlyName] = append(docs[q.FriendlyName], q.DocID)
		}
	}
	// Busy posts with reply threads, so every query has data to check.
	world := fakefb.NewWorld(fakefb.Spec{Seed: 5, Pages: 2, PostsPerPage: 6, PostSpacing: 20 * time.Hour,
		MaxComments: 40, ReplyProbability: 0.6, MaxReplies: 8, Depth2Prob: 0.1})
	fake := fakefb.NewServer(world, fakefb.Options{Docs: docs, InlineReply: true, Faults: faults})
	hs := httptest.NewServer(fake)
	t.Cleanup(hs.Close)

	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.FB.BaseURL = hs.URL
	cfg.FB.IdentityRPS, cfg.FB.IdentityBurst = 200, 20
	cfg.FB.RequestTimeout = 10 * time.Second
	for _, p := range world.Pages() {
		cfg.RegistrySync.CanaryPages = append(cfg.RegistrySync.CanaryPages, p.Vanity)
	}
	if tweak != nil {
		tweak(cfg)
	}
	s, reg, err := app.NewRegistrySync(ctx, cfg, db, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, s: s, reg: reg, fake: fake, world: world, seed: seed, cfg: cfg}
}

func (f *fixture) run() registrysync.Report {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := f.reg.Reload(ctx); err != nil {
		f.t.Fatal(err)
	}
	rep, err := f.s.Run(ctx)
	if err != nil {
		f.t.Fatalf("run: %v (%+v)", err, rep)
	}
	return rep
}

// rows returns name/doc_id -> status.
func (f *fixture) rows() map[string]string {
	f.t.Helper()
	rows, err := f.s.DB.Query(context.Background(), `SELECT name || '/' || doc_id, status FROM fb_queries`)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, st string
		if err := rows.Scan(&k, &st); err != nil {
			f.t.Fatal(err)
		}
		out[k] = st
	}
	return out
}

func names(seed registry.Seed) []string {
	var out []string
	for _, q := range seed.Queries {
		out = append(out, q.Name)
	}
	sort.Strings(out)
	return out
}

func verdicts(rep registrysync.Report) map[string]registrysync.Verdict {
	out := map[string]registrysync.Verdict{}
	for _, c := range rep.Checks {
		out[c.Query+"/"+c.DocID] = c.Verdict
	}
	return out
}

// rotate makes fakefb accept only new doc_ids, as after a Facebook deploy,
// and returns friendly name -> new doc_id.
func (f *fixture) rotate() map[string]string {
	docs := map[string][]string{}
	for _, q := range f.seed.Queries {
		docs[q.FriendlyName] = []string{q.DocID}
	}
	out := map[string]string{}
	for friendly, ids := range fakefb.RotatedDocs(docs) {
		f.fake.RotateDoc(friendly, ids[0])
		out[friendly] = ids[0]
	}
	return out
}

func TestSyncFollowsRotation(t *testing.T) {
	f := start(t, fakefb.Faults{}, nil)
	all := names(f.seed)

	// Nothing rotated: every active entry checks out.
	rep := f.run()
	if rep.Status != registrysync.StatusOK || len(rep.Candidates) != 0 || len(rep.Promoted) != 0 {
		t.Fatalf("steady state: %+v", rep)
	}
	v := verdicts(rep)
	for _, q := range f.seed.Queries {
		if v[q.Name+"/"+q.DocID] != registrysync.OK {
			t.Fatalf("%s: %v (%+v)", q.Name, v[q.Name+"/"+q.DocID], rep.Checks)
		}
	}

	// Facebook deploys: the old doc_ids are rejected and the bundles declare
	// new ones. One run discovers, checks and promotes them all.
	rotated := f.rotate()
	rep = f.run()
	t.Logf("after rotation: status=%s candidates=%v promoted=%d checks=%+v", rep.Status, rep.Candidates, len(rep.Promoted), rep.Checks)
	if rep.Status != registrysync.StatusOK || len(rep.Candidates) != len(all) || len(rep.Promoted) != len(all) {
		t.Fatalf("rotation: %+v", rep)
	}
	v = verdicts(rep)
	rows := f.rows()
	for _, q := range f.seed.Queries {
		next := rotated[q.FriendlyName]
		if v[q.Name+"/"+q.DocID] != registrysync.Stale || v[q.Name+"/"+next] != registrysync.OK {
			t.Fatalf("%s: old %v, new %v", q.Name, v[q.Name+"/"+q.DocID], v[q.Name+"/"+next])
		}
		if rows[q.Name+"/"+next] != registry.StatusActive || rows[q.Name+"/"+q.DocID] != registry.StatusFallback {
			t.Fatalf("%s: rows %v", q.Name, rows)
		}
	}
	// Crawlers see the promotion on their next reload.
	if err := f.reg.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if q, _ := f.reg.Get("timeline"); q.DocID != rotated["ProfileCometTimelineFeedRefetchQuery"] {
		t.Fatalf("registry still serves %s", q.DocID)
	}
	if fb, ok := f.reg.Fallback("timeline", q0(f.reg)); !ok || fb.DocID != docOf(f.seed, "timeline") {
		t.Fatalf("the old doc_id must stay as a fallback: %+v %v", fb, ok)
	}

	// The sync's own requests are counted apart from crawl traffic.
	if n := value(metrics.FBRequests.WithLabelValues(registrysync.ProbeQueryPrefix+"timeline", "registry_stale", "direct")); n < 1 {
		t.Fatalf("probe of the stale timeline id not counted under its own label: %v", n)
	}
	if len(rep.Discovered) != 3 || rep.Operations < 3 {
		t.Fatalf("discovered %v of %d operations", rep.Discovered, rep.Operations)
	}

	// Steady again: nothing new to record or promote.
	rep = f.run()
	if rep.Status != registrysync.StatusOK || len(rep.Candidates) != 0 || len(rep.Promoted) != 0 {
		t.Fatalf("after promotion: %+v", rep)
	}

	var n int
	if err := f.s.DB.QueryRow(context.Background(), `SELECT count(*) FROM registry_sync_runs WHERE status = 'ok'`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("runs recorded: %d %v", n, err)
	}
}

// A candidate recorded before the active entry's request inputs were
// replaced (an import) is checked, and promoted, with the new inputs; one
// set by hand keeps its own.
func TestSyncRefreshesCandidateInputs(t *testing.T) {
	f := start(t, fakefb.Faults{}, nil)
	ctx := context.Background()
	next := f.rotate()["ProfileCometTimelineFeedRefetchQuery"]
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO fb_queries (name, doc_id, friendly_name, variables_template, parser,
			parser_version, status, priority, source, check_failures)
		SELECT name, $1, friendly_name, '{"stale": true}', parser, parser_version, 'candidate', priority, 'bundle', 2
		FROM fb_queries WHERE name = 'timeline' AND status = 'active'`, next); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO fb_queries (name, doc_id, friendly_name, variables_template, parser,
			parser_version, status, priority, source)
		SELECT name, '1234567890123', friendly_name, '{"manual": 1}', parser, parser_version, 'candidate', priority, 'manual'
		FROM fb_queries WHERE name = 'timeline' AND status = 'active'`); err != nil {
		t.Fatal(err)
	}

	rep := f.run()
	if len(rep.Refreshed) != 1 || rep.Refreshed[0] != "timeline/"+next {
		t.Fatalf("refreshed %v, want [timeline/%s]", rep.Refreshed, next)
	}
	if v := verdicts(rep)["timeline/"+next]; v != registrysync.OK {
		t.Fatalf("refreshed candidate: %v (%+v)", v, rep.Checks)
	}
	var same, manualKept bool
	if err := f.s.DB.QueryRow(ctx, `SELECT
			(SELECT variables_template FROM fb_queries WHERE name = 'timeline' AND doc_id = $1) =
			(SELECT variables_template FROM fb_queries WHERE name = 'timeline' AND doc_id = $2),
			(SELECT variables_template FROM fb_queries WHERE name = 'timeline' AND doc_id = '1234567890123') = '{"manual": 1}'::jsonb`,
		next, docOf(f.seed, "timeline")).Scan(&same, &manualKept); err != nil {
		t.Fatal(err)
	}
	if !same || !manualKept {
		t.Fatalf("promoted with the active inputs: %v; manual candidate kept its own: %v", same, manualKept)
	}
	if rows := f.rows(); rows["timeline/"+next] != registry.StatusActive {
		t.Fatalf("not promoted: %v", rows)
	}

	// Nothing left to refresh.
	if rep = f.run(); len(rep.Refreshed) != 0 {
		t.Fatalf("second run refreshed %v", rep.Refreshed)
	}
}

func q0(r *registry.DB) string {
	q, _ := r.Get("timeline")
	return q.DocID
}

func docOf(s registry.Seed, name string) string {
	for _, q := range s.Queries {
		if q.Name == name {
			return q.DocID
		}
	}
	return ""
}

func TestSyncDryRunProposes(t *testing.T) {
	f := start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.Promote = false })
	f.rotate()
	rep := f.run()
	if rep.Status != registrysync.StatusDegraded || len(rep.Promoted) != 0 || len(rep.Proposed) != len(f.seed.Queries) ||
		len(rep.Failing) != len(f.seed.Queries) {
		t.Fatalf("dry run: %+v", rep)
	}
	for k, st := range f.rows() {
		if st == registry.StatusActive && !isSeed(f.seed, k) {
			t.Fatalf("dry run promoted %s", k)
		}
	}
}

func isSeed(s registry.Seed, k string) bool {
	for _, q := range s.Queries {
		if q.Name+"/"+q.DocID == k {
			return true
		}
	}
	return false
}

func TestSyncReportsDrift(t *testing.T) {
	// The timeline's shape changed: the doc_id is accepted, the parser
	// misses a required field. Nothing to promote; a person is needed.
	f := start(t, fakefb.Faults{DriftRequired: true}, nil)
	// The comment queries are still checked, on posts stored earlier.
	ctx := context.Background()
	if _, err := store.EnsurePartitions(ctx, f.s.DB, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	for _, p := range f.world.Pages() {
		busiest := p.Posts[0]
		for _, post := range p.Posts {
			if len(post.Comments) > len(busiest.Comments) {
				busiest = post
			}
		}
		if _, err := f.s.DB.Exec(ctx, `INSERT INTO posts (post_created_at, post_id, page_id, post_type, comment_count_total,
				content_hash, first_seen_at, last_seen_at) VALUES ($1, $2, $3, 'status', $4, '\x00', now(), now())`,
			busiest.CreatedAt, busiest.ID, p.ID, len(busiest.Comments)); err != nil {
			t.Fatal(err)
		}
	}
	rep := f.run()
	t.Logf("%+v", rep)
	if rep.Status != registrysync.StatusDegraded || !contains(rep.Failing, "timeline") || len(rep.Failing) != 1 || len(rep.Unchecked) != 0 {
		t.Fatalf("drift: %+v", rep)
	}
	v := verdicts(rep)
	if v["timeline/"+docOf(f.seed, "timeline")] != registrysync.Drift || v["comments/"+docOf(f.seed, "comments")] != registrysync.OK ||
		v["replies/"+docOf(f.seed, "replies")] != registrysync.OK {
		t.Fatalf("verdicts %v", v)
	}
}

func TestSyncRetiresFailingCandidates(t *testing.T) {
	f := start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.RetireAfter = 2 })
	ctx := context.Background()
	// A candidate Facebook does not accept (recorded by an earlier run).
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO fb_queries (name, doc_id, friendly_name, variables_template, parser,
			parser_version, status, priority, source)
		SELECT name, '1111111111111111', friendly_name, variables_template, parser, parser_version, 'candidate', priority, 'bundle'
		FROM fb_queries WHERE name = 'replies'`); err != nil {
		t.Fatal(err)
	}
	rep := f.run()
	if verdicts(rep)["replies/1111111111111111"] != registrysync.Stale || f.rows()["replies/1111111111111111"] != registry.StatusCandidate {
		t.Fatalf("first failure: %+v", rep.Checks)
	}
	rep = f.run()
	if !contains(rep.Retired, "replies/1111111111111111") || f.rows()["replies/1111111111111111"] != registry.StatusRetired {
		t.Fatalf("second failure must retire it: %+v", rep)
	}
	if rep.Status != registrysync.StatusOK {
		t.Fatalf("the active entries are fine: %+v", rep)
	}
}

// A candidate that works but is not what the bundles declare is kept as a
// fallback, ahead of an older one, although it was never promoted.
func TestSyncKeepsWorkingSpare(t *testing.T) {
	f := start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.KeepFallbacks = 1 })
	ctx := context.Background()
	active := docOf(f.seed, "replies")
	f.fake.AcceptDocs("Depth1CommentsListPaginationQuery", active, "2222222222222222")
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO fb_queries (name, doc_id, friendly_name, variables_template, parser,
			parser_version, status, priority, source, promoted_at, last_ok_at)
		SELECT name, d.id, friendly_name, variables_template, parser, parser_version, d.st, priority, 'bundle', d.at, d.at
		FROM fb_queries, (VALUES ('2222222222222222', 'candidate', NULL::timestamptz),
			('3333333333333333', 'fallback', now() - interval '10 days')) AS d(id, st, at)
		WHERE name = 'replies'`); err != nil {
		t.Fatal(err)
	}
	rep := f.run()
	rows := f.rows()
	if rows["replies/2222222222222222"] != registry.StatusFallback || rows["replies/3333333333333333"] != registry.StatusRetired ||
		rows["replies/"+active] != registry.StatusActive || len(rep.Promoted) != 0 {
		t.Fatalf("want the working spare kept and the old fallback retired: %v %+v", rows, rep)
	}
}

// A candidate the bundles no longer declare lacks a variable nobody can
// learn any more, so its checks prove nothing. While the entry they do
// declare works, it is retired like one that fails. A candidate they still
// declare stays.
func TestSyncRetiresSupersededCandidates(t *testing.T) {
	f := start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.RetireAfter = 2 })
	ctx := context.Background()
	active := docOf(f.seed, "timeline")
	f.fake.AcceptDocs(timelineQuery, active, "4444444444444444")
	f.fake.RequireOfDoc("4444444444444444", newSwitch)
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO fb_queries (name, doc_id, friendly_name, variables_template, parser,
			parser_version, status, priority, source)
		SELECT name, '4444444444444444', friendly_name, variables_template, parser, parser_version, 'candidate', priority, 'bundle'
		FROM fb_queries WHERE name = 'timeline'`); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{registry.StatusCandidate, registry.StatusRetired} {
		rep := f.run()
		if v := verdicts(rep)["timeline/4444444444444444"]; v != registrysync.Inconclusive {
			t.Fatalf("run %d: verdict %s: %+v", i+1, v, rep.Checks)
		}
		if got := f.rows()["timeline/4444444444444444"]; got != want || rep.Status != registrysync.StatusOK {
			t.Fatalf("run %d: %s, want %s: %+v", i+1, got, want, rep)
		}
	}

	// The same candidate is what the bundles declare: it may only lack the
	// variable, and stays.
	f = start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.RetireAfter = 1 })
	next := f.rotate()[timelineQuery]
	f.fake.AcceptDocs(timelineQuery, next, active)
	f.fake.RequireOfDoc(next, newSwitch)
	if rep := f.run(); f.rows()["timeline/"+next] != registry.StatusCandidate || f.rows()["timeline/"+active] != registry.StatusActive {
		t.Fatalf("the declared candidate: %v %+v", f.rows(), rep)
	}
}

// The busiest post often has no reply thread. The check of the replies
// query looks for one in the page's other posts, then in the stored ones.
func TestSyncFindsAReplyThread(t *testing.T) {
	replies := func(rep registrysync.Report) registrysync.Verdict {
		for k, v := range verdicts(rep) {
			if strings.HasPrefix(k, "replies/") {
				return v
			}
		}
		return ""
	}
	// threadsOnlyOn leaves replies under one post of the only canary page:
	// the one with the keep-th most comments among its timeline's first
	// five, or (keep < 0) the one after those.
	threadsOnlyOn := func(keep int) (*fixture, *fakefb.Page, *fakefb.Post) {
		f := start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.CanaryPages = c.RegistrySync.CanaryPages[:1] })
		page := f.world.PageByRef(f.cfg.RegistrySync.CanaryPages[0])
		posts := slices.Clone(page.Posts)
		slices.SortStableFunc(posts, func(a, b *fakefb.Post) int { return b.CreatedAt.Compare(a.CreatedAt) })
		for _, p := range posts[:6] {
			if err := f.world.AddComments(p.ID, 9); err != nil {
				t.Fatal(err)
			}
		}
		shown := posts[:5]
		slices.SortStableFunc(shown, func(a, b *fakefb.Post) int { return len(b.Comments) - len(a.Comments) })
		with := posts[5]
		if keep >= 0 {
			with = shown[keep]
		}
		for _, p := range posts {
			p.Pinned = false
			for _, c := range p.Comments {
				c.Replies = nil
			}
		}
		// Two replies under a third of its comments, and as many comments
		// fewer: its count, and so its place, stay.
		n := len(with.Comments) / 3
		with.Comments = with.Comments[:len(with.Comments)-2*n]
		for _, c := range with.Comments[len(with.Comments)-n:] {
			for i := range int64(2) {
				c.Replies = append(c.Replies, &fakefb.Comment{ID: c.ID + 7_000_000 + i*1_000_000, PostID: with.ID, Author: c.Author,
					Text: "a reply", CreatedAt: c.CreatedAt, Depth: 1, Parent: c})
			}
		}
		return f, page, with
	}
	f, _, _ := threadsOnlyOn(3)
	if rep := f.run(); replies(rep) != registrysync.OK || !rep.Checked() {
		t.Fatalf("a thread under the fourth post: %+v", rep)
	}

	f, page, post := threadsOnlyOn(-1)
	if rep := f.run(); replies(rep) != registrysync.Inconclusive || rep.Checked() {
		t.Fatalf("no thread to be seen: %+v", rep)
	}
	ctx := context.Background()
	if _, err := store.EnsurePartitions(ctx, f.s.DB, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO posts (post_created_at, post_id, page_id, post_type, comment_count_total, content_hash, first_seen_at, last_seen_at)
		SELECT date_trunc('hour', now()) - interval '5 days', id, $2, 'status', n, '\x01', now(), now() FROM (VALUES ($1::bigint, 1), (1, 900), (2, 800), (3, 700), (4, 600)) v(id, n)`, post.ID, page.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO comments (post_created_at, created_at, comment_id, post_id, page_id, depth, reply_count, content_hash, first_seen_at, last_seen_at)
		SELECT post_created_at, now(), $1::bigint, post_id, page_id, 0, 2, '\x01', now(), now() FROM posts WHERE post_id = $2`, post.Comments[0].ID, post.ID); err != nil {
		t.Fatal(err)
	}
	if rep := f.run(); replies(rep) != registrysync.OK || !rep.Checked() {
		t.Fatalf("a thread under a stored post: %+v", rep)
	}
}

// A run's sessions go to the crawlers: each cost a page load, and only a
// few requests of it are used.
func TestSyncHandsItsSessionsOver(t *testing.T) {
	f := start(t, fakefb.Faults{}, nil)
	rdb := testenv.Redis(t)
	ns := testenv.TopicPrefix()
	f.cfg.Kafka.TopicPrefix = ns
	s, _, err := app.NewRegistrySync(context.Background(), f.cfg, f.s.DB, rdb, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.s = s
	rep := f.run()
	store := &session.RedisStore{R: rdb, NS: ns}
	got, err := store.TakeOrphans(context.Background(), "a crawler")
	if err != nil || len(got) != 1 || len(got[0].Sessions) != 2 || rep.HandedOver != 2 {
		t.Fatalf("handed over %d: %+v %v", rep.HandedOver, got, err)
	}
	for _, s := range got[0].Sessions {
		if !s.Tokens.Valid() || s.Requests == 0 {
			t.Fatalf("session: %+v", s)
		}
	}
	// Off with the crawlers' setting: they would take all, used or not.
	f.cfg.Crawler.ResumeByNeed = false
	if f.s, _, err = app.NewRegistrySync(context.Background(), f.cfg, f.s.DB, rdb, nil); err != nil {
		t.Fatal(err)
	}
	rep = f.run()
	if got, err = store.TakeOrphans(context.Background(), "a crawler"); err != nil || len(got) != 0 || rep.HandedOver != 0 {
		t.Fatalf("off: %d %+v %v", rep.HandedOver, got, err)
	}
}

// A run whose probes are all blocked validates nothing: it is not a
// success for the staleness alert.
func TestSyncAllBlockedIsNotASuccess(t *testing.T) {
	f := start(t, fakefb.Faults{RateLimitEvery: 1}, nil)
	metrics.RegistrySyncLastSuccess.Set(0)
	rep := f.run()
	if rep.Status != registrysync.StatusDegraded || rep.Checked() || len(rep.Unchecked) != len(f.seed.Queries) {
		t.Fatalf("all blocked: %+v", rep)
	}
	if v := value(metrics.RegistrySyncLastSuccess); v != 0 {
		t.Fatalf("last success advanced to %v", v)
	}
	if err := f.s.InitMetrics(context.Background()); err != nil || value(metrics.RegistrySyncLastSuccess) != 0 {
		t.Fatalf("a stored all-blocked run counted as a success: %v", err)
	}
}

func TestSyncSkipsWhileAnotherRunHoldsTheLock(t *testing.T) {
	f := start(t, fakefb.Faults{}, nil)
	ctx := context.Background()
	if _, err := f.s.DB.Exec(ctx, `INSERT INTO leases (name, holder, until) VALUES ($1, 'another-pod', now() + interval '1 minute')`,
		registrysync.LeaseName); err != nil {
		t.Fatal(err)
	}
	if rep, err := f.s.Run(ctx); err != nil || rep.Status != registrysync.StatusSkipped {
		t.Fatalf("want skipped: %+v %v", rep, err)
	}
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// value reads a counter or gauge.
func value(m prometheus.Metric) float64 {
	var pb dto.Metric
	_ = m.Write(&pb)
	if c := pb.GetCounter(); c != nil {
		return c.GetValue()
	}
	return pb.GetGauge().GetValue()
}

// A rotated doc_id the bundles do not declare is read from the request the
// rendered canary page makes itself (fb.browser), then checked and
// promoted like any candidate.
func TestSyncRendersOperationsTheBundlesOmit(t *testing.T) {
	if _, err := browser.FindBinary(""); err != nil {
		t.Skip(err)
	}
	testenv.Chromium(t)
	f := start(t, fakefb.Faults{}, func(c *config.Config) {
		c.FB.Browser.Enabled = true
		c.FB.Browser.Timeout = time.Minute
	})
	rotated := f.rotate()
	f.fake.OmitFromBundle("ProfileCometTimelineFeedRefetchQuery")
	rep := f.run()
	t.Logf("rendered %v, candidates %v, promoted %d", rep.Rendered, rep.Candidates, len(rep.Promoted))
	want := rotated["ProfileCometTimelineFeedRefetchQuery"]
	if rep.Rendered["ProfileCometTimelineFeedRefetchQuery"] != want || f.rows()["timeline/"+want] != registry.StatusActive ||
		len(rep.NotFound) != 0 || rep.Status != registrysync.StatusOK {
		t.Fatalf("render discovery: %+v", rep)
	}
}
