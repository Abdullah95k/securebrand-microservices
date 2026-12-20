package relevance

import (
	"context"
	"slices"
	"testing"

	contracts "github.com/abdullah95k/securebrand-contracts"

	"github.com/abdullah95k/securebrand-microservices/internal/discovery"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// The Iraq filter adds the keywords the keyword table holds for its
// places: one stored under the contract's form of a group's name counts in
// that group, with the source's keyword ID; one turned off, or of another
// group, doesn't count. Synthetic spellings only.
func TestRefresh(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	t.Cleanup(func() { current.Store(New(seed())) })
	g := contracts.KeywordGroup("salah_al_din") // salah-al-din
	id := contracts.KeywordID(g, "ar-Latn", "zqxville")
	if _, err := discovery.Sync(ctx, db, discovery.SourceVariant, "k1", []discovery.SourceKeyword{
		{Term: "zqxville", Language: "ar-Latn", Group: g, KeywordID: id, Enabled: true},
		{Term: "qqzton", Language: "en", Group: "someone-elses-brand", Enabled: true},
		{Term: "wvvpost", Language: "en", Group: g, Enabled: false},
	}); err != nil {
		t.Fatal(err)
	}
	text := Input{Texts: []string{"a day out in Zqxville, then qqzton and wvvpost"}}
	if r := Default().Check(text); len(r.Rules) != 0 {
		t.Fatalf("before the refresh: %v", r.Rules)
	}
	n, err := Refresh(ctx, db)
	if err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	r := Default().Check(text)
	if !slices.Equal(r.Rules, []string{"place-salah_al_din"}) || !slices.Equal(r.KeywordIDs, []string{id}) {
		t.Fatalf("after the refresh: %v %v", r.Rules, r.KeywordIDs)
	}
	// The embedded list still counts.
	if r := Default().Check(Input{Texts: []string{"أفضل مطعم في العراق"}}); !slices.Equal(r.Rules, []string{RuleRegion}) {
		t.Fatalf("the embedded list: %v", r.Rules)
	}
	// Turned off at its source: gone at the next refresh.
	if _, err := discovery.Sync(ctx, db, discovery.SourceVariant, "k1", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := Refresh(ctx, db); err != nil {
		t.Fatal(err)
	}
	if r := Default().Check(text); len(r.Rules) != 0 {
		t.Fatalf("after it left: %v", r.Rules)
	}
}
