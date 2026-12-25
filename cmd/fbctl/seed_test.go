package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/registry"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func parseSeed(t *testing.T, name string) registry.Seed {
	t.Helper()
	b, err := configs.FS.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	s, err := registry.ParseSeed(b)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Facebook's real entries cover every query of the placeholder seed, with
// the same parser and the same caller values.
func TestFacebookSeedCoversEveryQuery(t *testing.T) {
	fake, real := parseSeed(t, "queries.seed.yaml"), parseSeed(t, facebookSeed)
	if q := registry.PlaceholderQueries(real); len(q) > 0 {
		t.Fatalf("placeholders among the real entries: %v", q)
	}
	if !reflect.DeepEqual(fake.ClientParams, real.ClientParams) {
		t.Fatalf("client params differ: %v, %v", fake.ClientParams, real.ClientParams)
	}
	callerValues := func(q registry.Query) []string {
		var vars map[string]any
		if err := json.Unmarshal(q.Variables, &vars); err != nil {
			t.Fatal(err)
		}
		var out []string
		for k, v := range vars {
			if s, ok := v.(string); ok && strings.HasPrefix(s, "{{") {
				out = append(out, k+"="+s)
			}
		}
		slices.Sort(out)
		return out
	}
	byName := map[string]registry.Query{}
	for _, q := range real.Queries {
		byName[q.Name] = q
	}
	for _, f := range fake.Queries {
		r, ok := byName[f.Name]
		if !ok || r.FriendlyName != f.FriendlyName || r.Parser != f.Parser || r.ParserVersion != f.ParserVersion || r.Status != registry.StatusActive {
			t.Errorf("%s: real entry %v %+v", f.Name, ok, r)
			continue
		}
		if a, b := callerValues(f), callerValues(r); !slices.Equal(a, b) {
			t.Errorf("%s: caller values %v, want %v", f.Name, b, a)
		}
	}
}

func activeDocs(t *testing.T, db *pgxpool.Pool) map[string]string {
	t.Helper()
	qs, err := registry.List(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, q := range qs {
		if q.Status == registry.StatusActive {
			out[q.Name] = q.Source + "/" + q.DocID
		}
	}
	return out
}

// A new database for real Facebook is ready after `fbctl migrate up`: no
// placeholder id is active. For fakefb the placeholders stay.
func TestMigrateSeedsRealQueriesForFacebook(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	real := parseSeed(t, facebookSeed)

	db := testenv.Postgres(t)
	cfg.Postgres.DSN, cfg.FB.BaseURL = db.Config().ConnString(), "http://fakefb:8090"
	if err := migrate(ctx, cfg, "up"); err != nil {
		t.Fatal(err)
	}
	if got := activeDocs(t, db)["timeline"]; got != "seed/9000000000000001" {
		t.Fatalf("fakefb's timeline entry: %s", got)
	}

	cfg.FB.BaseURL = "https://www.facebook.com"
	if err := migrate(ctx, cfg, "up"); err != nil {
		t.Fatal(err)
	}
	got := activeDocs(t, db)
	for _, q := range real.Queries {
		if got[q.Name] != "seed/"+q.DocID {
			t.Errorf("%s: active %s, want the real %s", q.Name, got[q.Name], q.DocID)
		}
	}
	qs, err := registry.List(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if missing := registry.NotReady(qs); len(missing) > 0 {
		t.Fatalf("not ready: %v", missing)
	}

	// A registry file replaces the built-in entries, also with --keep-promoted
	// (the pilot loads its own at every start), and then stays.
	file := filepath.Join(t.TempDir(), "registry.yaml")
	own := real
	own.Queries = slices.Clone(real.Queries)
	own.Queries[4].DocID = "31415926535897932"
	b, err := registry.MarshalSeed(own)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := registryImport(ctx, cfg, []string{"--file", file, "--keep-promoted"}); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, cfg, "up"); err != nil {
		t.Fatal(err)
	}
	if got = activeDocs(t, db); got["replies"] != "import/31415926535897932" || got["timeline"] != "import/"+real.Queries[0].DocID {
		t.Fatalf("after the pilot's import and a deploy: %v", got)
	}

	// What registry-sync promoted since is kept by the next deploy.
	next := real.Queries[0]
	next.DocID, next.Source, next.Variables = "24785123456789012", "bundle", json.RawMessage(`{"new": true}`)
	if err := registry.Upsert(ctx, db, next); err != nil {
		t.Fatal(err)
	}
	want := activeDocs(t, db)
	if err := migrate(ctx, cfg, "up"); err != nil {
		t.Fatal(err)
	}
	if got = activeDocs(t, db); !reflect.DeepEqual(got, want) || got[next.Name] != "bundle/24785123456789012" {
		t.Fatalf("after another deploy: %v, want %v", got, want)
	}

	// A query without a real entry fails the deploy and is named.
	if err := registry.Upsert(ctx, db, registry.Query{Name: "newquery", DocID: "9000000000000009", FriendlyName: "NewQuery",
		Variables: json.RawMessage(`{}`), Parser: "timeline", ParserVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, cfg, "up"); err == nil || !strings.Contains(err.Error(), "[newquery]") {
		t.Fatalf("a placeholder left active: %v", err)
	}
}

// While registry-sync is off, nothing will bring missing ids: `fbctl pages
// seed` doesn't wait for them, registers nothing and lets the deploy finish.
func TestPagesSeedDoesNotWaitForAStoppedRegistrySync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db := testenv.Postgres(t)
	if err := registry.ApplySeed(ctx, db, parseSeed(t, "queries.seed.yaml")); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Postgres.DSN, cfg.FB.BaseURL = db.Config().ConnString(), "https://www.facebook.com"
	cfg.Pages.Seed = []string{"https://www.facebook.com/brand0"}
	// Going any further than the registry fails on these.
	cfg.Redis.Addr, cfg.Kafka.Brokers = "127.0.0.1:1", []string{"127.0.0.1:1"}

	if err := pagesSeed(ctx, cfg, []string{"--registry-sync=false"}); err != nil {
		t.Fatalf("registry-sync off: %v", err)
	}
	var pages int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM page_schedule`).Scan(&pages); err != nil || pages != 0 {
		t.Fatalf("pages registered: %d %v", pages, err)
	}
	// With it on, a wait that ends without the ids is still an error.
	if err := pagesSeed(ctx, cfg, []string{"--wait", "1ms"}); err == nil || !strings.Contains(err.Error(), "timeline") {
		t.Fatalf("registry-sync on: %v, want the missing queries named", err)
	}
}
