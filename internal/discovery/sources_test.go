package discovery_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/discovery"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// row is one keyword as the table holds it.
type row struct {
	Source, Key, KeywordID string
	Enabled, Removed, Held bool
}

func keywordRow(t *testing.T, db *pgxpool.Pool, term, lang string) (row, bool) {
	t.Helper()
	var r row
	err := db.QueryRow(context.Background(), `SELECT source, source_key, coalesce(keyword_id, ''), enabled, removed_at IS NOT NULL, held
		FROM discovery_keywords WHERE normalized = $1 AND language = $2`, discovery.Normalize(term), lang).
		Scan(&r.Source, &r.Key, &r.KeywordID, &r.Enabled, &r.Removed, &r.Held)
	return r, err == nil
}

func writeList(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

// The shared keyword list is synced into the keyword table: added, turned
// off when it leaves, back on when it returns; a keyword a person turned
// off stays off; a spelling another source has keeps that source; an empty
// or missing file changes nothing. All terms are synthetic.
func TestKeywordListSync(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	// A keyword a person added before the list existed.
	if _, _, err := discovery.AddKeyword(ctx, db, "Delta Brand", "en", "manual-group", true); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "keywords.tsv")
	writeList(t, path, "# term\tlanguage\tgroup\n\nAlpha Brand\ten\tbrands\nبيتا\tar\nDelta Brand\ten\nGamma\tfr\nno language here\nwalla zain\tar-Latn\n")
	ls := &discovery.ListSync{DB: db, Path: path}
	if err := ls.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	alpha, ok := keywordRow(t, db, "Alpha Brand", "en")
	if !ok || alpha != (row{Source: "list", KeywordID: contracts.KeywordID("brands", "en", "Alpha Brand"), Enabled: true}) {
		t.Fatalf("alpha: %+v %v", alpha, ok)
	}
	if r, ok := keywordRow(t, db, "بيتا", "ar"); !ok || r.Source != "list" || !r.Enabled {
		t.Fatalf("beta: %+v %v", r, ok)
	}
	// Arabizi is kept with the Latin spellings (en); its ID keeps ar-latn.
	if r, ok := keywordRow(t, db, "walla zain", "en"); !ok || r.KeywordID != contracts.KeywordID(contracts.KeywordGroup("walla zain"), "ar-latn", "walla zain") || !r.Enabled {
		t.Fatalf("arabizi: %+v %v", r, ok)
	}
	// Already listed by a person: it stays theirs.
	if r, _ := keywordRow(t, db, "Delta Brand", "en"); r.Source != "manual" || !r.Enabled {
		t.Fatalf("delta: %+v", r)
	}
	// A language fbs doesn't search in is skipped.
	if _, ok := keywordRow(t, db, "Gamma", "fr"); ok {
		t.Fatal("gamma stored")
	}

	// A person turns Alpha off: it is held.
	ks, err := discovery.ListKeywords(ctx, db, discovery.KeywordFilter{Group: "brands"})
	if err != nil || len(ks) != 1 {
		t.Fatalf("%v %v", ks, err)
	}
	off := false
	if k, err := discovery.UpdateKeyword(ctx, db, ks[0].ID, discovery.KeywordUpdate{Enabled: &off}); err != nil || !k.Held || k.Enabled || k.Source != "list" {
		t.Fatalf("%+v %v", k, err)
	}

	// The same file again changes nothing.
	if err := ls.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	// Beta leaves the list: turned off, not deleted. Alpha stays off.
	writeList(t, path, "Alpha Brand\ten\tbrands\nwalla zain\tar-Latn\n")
	if err := ls.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if r, ok := keywordRow(t, db, "بيتا", "ar"); !ok || r.Enabled || !r.Removed {
		t.Fatalf("beta after leaving: %+v %v", r, ok)
	}
	if r, _ := keywordRow(t, db, "Alpha Brand", "en"); r.Enabled || !r.Held {
		t.Fatalf("held alpha: %+v", r)
	}
	// It comes back: on again.
	writeList(t, path, "Alpha Brand\ten\tbrands\nبيتا\tar\nwalla zain\tar-Latn\n")
	if err := ls.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if r, _ := keywordRow(t, db, "بيتا", "ar"); !r.Enabled || r.Removed {
		t.Fatalf("beta back: %+v", r)
	}
	// An empty or missing list changes nothing.
	writeList(t, path, "# nothing yet\n")
	if err := ls.Tick(ctx); err == nil {
		t.Fatal("an empty list was applied")
	}
	if err := (&discovery.ListSync{DB: db, Path: path + ".missing"}).Tick(ctx); err == nil {
		t.Fatal("a missing list was applied")
	}
	if r, _ := keywordRow(t, db, "بيتا", "ar"); !r.Enabled {
		t.Fatalf("beta after an empty list: %+v", r)
	}
	// The person turns Alpha on again: released, and the list keeps it on.
	on := true
	if k, err := discovery.UpdateKeyword(ctx, db, ks[0].ID, discovery.KeywordUpdate{Enabled: &on}); err != nil || k.Held || !k.Enabled {
		t.Fatalf("%+v %v", k, err)
	}
}

func provenance() *analysisv1.Provenance {
	return &analysisv1.Provenance{Producer: "analysis-test", AnalysisVersion: 1, AnalyzedAt: timestamppb.Now()}
}

// variants builds a valid analysis.keyword_variants.v1 record for a
// synthetic keyword of group g.
func variants(version uint32, g string, vs ...*analysisv1.KeywordVariant) (string, []byte) {
	id := contracts.KeywordID(g, "en", "Omega Brand")
	for _, v := range vs {
		v.KeywordId = contracts.KeywordID(g, v.GetLanguage(), v.GetSpelling())
		if v.Kind == analysisv1.VariantKind_VARIANT_KIND_UNSPECIFIED {
			v.Kind = analysisv1.VariantKind(1)
		}
	}
	b, err := proto.Marshal(&analysisv1.KeywordVariants{EventId: "e1", KeywordId: id, Spelling: "Omega Brand", Group: g, Language: "en",
		Variants: vs, InputHash: "h", Provenance: provenance(), Version: version, GeneratedAt: timestamppb.Now()})
	if err != nil {
		panic(err)
	}
	return id, b
}

func record(key string, value []byte) *kgo.Record { return &kgo.Record{Key: []byte(key), Value: value} }

// Analysis's variants become keywords: the highest version wins, an
// ambiguous variant is kept off, Arabizi is stored with the Latin
// spellings, a tombstone turns the set off, and an invalid record is
// skipped.
func TestAnalysisVariants(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	in := &discovery.AnalysisIntake{DB: db, Production: true}
	v := func(spelling, lang string, ambiguous bool) *analysisv1.KeywordVariant {
		return &analysisv1.KeywordVariant{Spelling: spelling, Language: lang, Ambiguous: ambiguous}
	}
	key, b := variants(2, "omega", v("اوميغا", "ar", false), v("omiga", "ar-Latn", false), v("om", "en", true))
	if err := in.Variants(ctx, record(key, b)); err != nil {
		t.Fatal(err)
	}
	if r, ok := keywordRow(t, db, "اوميغا", "ar"); !ok || r.Source != "variant" || r.Key != key || !r.Enabled ||
		r.KeywordID != contracts.KeywordID("omega", "ar", "اوميغا") {
		t.Fatalf("ar variant: %+v %v", r, ok)
	}
	if r, ok := keywordRow(t, db, "omiga", "en"); !ok || !r.Enabled || r.KeywordID != contracts.KeywordID("omega", "ar-Latn", "omiga") {
		t.Fatalf("arabizi variant: %+v %v", r, ok)
	}
	if r, ok := keywordRow(t, db, "om", "en"); !ok || r.Enabled {
		t.Fatalf("ambiguous variant: %+v %v", r, ok)
	}
	// An older version read again changes nothing.
	key1, b1 := variants(1, "omega", v("قديم", "ar", false))
	if err := in.Variants(ctx, record(key1, b1)); err != nil {
		t.Fatal(err)
	}
	if _, ok := keywordRow(t, db, "قديم", "ar"); ok {
		t.Fatal("an older version was applied")
	}
	if r, _ := keywordRow(t, db, "omiga", "en"); !r.Enabled {
		t.Fatalf("after an older version: %+v", r)
	}
	// A newer one drops a variant and makes the ambiguous one clear.
	_, b3 := variants(3, "omega", v("اوميغا", "ar", false), v("om", "en", false))
	if err := in.Variants(ctx, record(key, b3)); err != nil {
		t.Fatal(err)
	}
	if r, _ := keywordRow(t, db, "omiga", "en"); r.Enabled || !r.Removed {
		t.Fatalf("dropped variant: %+v", r)
	}
	if r, _ := keywordRow(t, db, "om", "en"); !r.Enabled {
		t.Fatalf("no longer ambiguous: %+v", r)
	}
	// Invalid records are skipped: a bad keyword ID, a key that isn't the
	// record's, bytes that aren't one.
	bad := &analysisv1.KeywordVariants{EventId: "e2", KeywordId: "not an id", Spelling: "x", Group: "omega", Language: "en",
		InputHash: "h", Provenance: provenance(), Version: 9}
	bb, _ := proto.Marshal(bad)
	for _, r := range []*kgo.Record{record("not an id", bb), record("other:en:key", b3), record(key, []byte{0xff, 0x01}), record("", b3)} {
		if err := in.Variants(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if r, _ := keywordRow(t, db, "اوميغا", "ar"); !r.Enabled {
		t.Fatalf("after invalid records: %+v", r)
	}
	// A tombstone: the keyword left the list; its variants are turned off.
	if err := in.Variants(ctx, record(key, nil)); err != nil {
		t.Fatal(err)
	}
	for _, s := range [][2]string{{"اوميغا", "ar"}, {"om", "en"}} {
		if r, ok := keywordRow(t, db, s[0], s[1]); !ok || r.Enabled || !r.Removed {
			t.Fatalf("%s after the tombstone: %+v %v", s[0], r, ok)
		}
	}
	// The keyword returns to the list: analysis starts again at version 1.
	_, b4 := variants(1, "omega", v("اوميغا", "ar", false))
	if err := in.Variants(ctx, record(key, b4)); err != nil {
		t.Fatal(err)
	}
	if r, _ := keywordRow(t, db, "اوميغا", "ar"); !r.Enabled || r.Removed {
		t.Fatalf("after the keyword returned: %+v", r)
	}
}

func discovered(version uint32, spelling string, pinned bool, expires time.Time) (string, []byte) {
	id := contracts.KeywordID("omega", "ar", spelling)
	m := &analysisv1.DiscoveredKeyword{EventId: "e1", KeywordId: id, Spelling: spelling, Group: "omega", Language: "ar", Script: "arabic",
		Source: analysisv1.DiscoverySource_DISCOVERY_SOURCE_HASHTAG, Score: 0.7, FirstSeenAt: timestamppb.Now(),
		Provenance: provenance(), Version: version, DecidedAt: timestamppb.Now()}
	if pinned {
		m.Pinned, m.Source = true, analysisv1.DiscoverySource_DISCOVERY_SOURCE_PINNED
	} else {
		m.ExpiresAt = timestamppb.New(expires)
	}
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	return id, b
}

// Discovered keywords become keywords; one already past its expiry is kept
// off, and a tombstone turns it off.
func TestAnalysisDiscovered(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	in := &discovery.AnalysisIntake{DB: db, Production: true, Now: func() time.Time { return now }}
	live, b := discovered(1, "وسم_تجربة", false, now.Add(24*time.Hour))
	if err := in.Discovered(ctx, record(live, b)); err != nil {
		t.Fatal(err)
	}
	if r, ok := keywordRow(t, db, "وسم_تجربة", "ar"); !ok || r.Source != "discovered" || r.Key != live || !r.Enabled || r.KeywordID != live {
		t.Fatalf("live: %+v %v", r, ok)
	}
	pinned, b := discovered(1, "مثبت", true, time.Time{})
	if err := in.Discovered(ctx, record(pinned, b)); err != nil {
		t.Fatal(err)
	}
	if r, _ := keywordRow(t, db, "مثبت", "ar"); !r.Enabled {
		t.Fatalf("pinned: %+v", r)
	}
	old, b := discovered(1, "منتهي", false, now.Add(-time.Hour))
	if err := in.Discovered(ctx, record(old, b)); err != nil {
		t.Fatal(err)
	}
	if r, ok := keywordRow(t, db, "منتهي", "ar"); !ok || r.Enabled {
		t.Fatalf("expired: %+v %v", r, ok)
	}
	if err := in.Discovered(ctx, record(live, nil)); err != nil {
		t.Fatal(err)
	}
	if r, _ := keywordRow(t, db, "وسم_تجربة", "ar"); r.Enabled || !r.Removed {
		t.Fatalf("after the tombstone: %+v", r)
	}
}

// A keyword that left its source is taken over by the next source set that
// lists it; one still listed keeps its source.
func TestSyncTakeover(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	kw := func(term string) discovery.SourceKeyword {
		return discovery.SourceKeyword{Term: term, Language: "en", Group: "g", Enabled: true}
	}
	if _, err := discovery.Sync(ctx, db, discovery.SourceVariant, "a", []discovery.SourceKeyword{kw("shared one"), kw("shared two")}); err != nil {
		t.Fatal(err)
	}
	// Set b lists both: they stay a's.
	st, err := discovery.Sync(ctx, db, discovery.SourceVariant, "b", []discovery.SourceKeyword{kw("shared one"), kw("shared two")})
	if err != nil || st.Added != 0 {
		t.Fatalf("%+v %v", st, err)
	}
	if r, _ := keywordRow(t, db, "shared one", "en"); r.Key != "a" || !r.Enabled {
		t.Fatalf("%+v", r)
	}
	// a drops "shared one"; b lists it again: b takes it over, on.
	if _, err := discovery.Sync(ctx, db, discovery.SourceVariant, "a", []discovery.SourceKeyword{kw("shared two")}); err != nil {
		t.Fatal(err)
	}
	st, err = discovery.Sync(ctx, db, discovery.SourceVariant, "b", []discovery.SourceKeyword{kw("shared one"), kw("shared two")})
	if err != nil || st.Returned != 1 {
		t.Fatalf("%+v %v", st, err)
	}
	if r, _ := keywordRow(t, db, "shared one", "en"); r.Key != "b" || !r.Enabled || r.Removed {
		t.Fatalf("%+v", r)
	}
	if r, _ := keywordRow(t, db, "shared two", "en"); r.Key != "a" {
		t.Fatalf("%+v", r)
	}
}
