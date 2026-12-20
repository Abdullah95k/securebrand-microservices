package relevance

import (
	"slices"
	"testing"
)

// Synthetic text only.
func TestCheck(t *testing.T) {
	for _, c := range []struct {
		name     string
		in       Input
		rules    []string
		relevant bool
		keyword  string // one of the matched keyword IDs
	}{
		{"phone with code", Input{Texts: []string{"Call us: +964 770 123 4567"}}, []string{RulePhone}, true, ""},
		{"phone in Arabic digits", Input{Texts: []string{"للتواصل ٠٧٨٠١٢٣٤٥٦٧"}}, []string{RulePhone}, true, ""},
		{"local landline-looking number", Input{Texts: []string{"tel 0612345678901"}}, nil, false, ""},
		{"Iraq named", Input{Texts: []string{"أفضل مطعم في العراق"}}, []string{RuleRegion}, true, "iraq:ar:العراق"},
		{"place with prefix", Input{Texts: []string{"افتتاح فرعنا الجديد وبغداد"}}, []string{"place-baghdad"}, false, "baghdad:ar:بغداد"},
		{"place and dialect", Input{Texts: []string{"شلونكم اهل بغداد"}}, []string{RuleDialect, "place-baghdad"}, true, ""},
		{"Latin place as a word only", Input{Texts: []string{"Kutch embroidery from India"}}, nil, false, ""},
		{"Latin region", Input{Texts: []string{"Iraqi food in Erbil"}}, []string{"place-erbil", RuleRegion}, true, ""},
		{"Sorani", Input{Texts: []string{"بەخێربێن بۆ پەڕەکەمان"}}, []string{RuleSorani}, false, ""},
		{".iq site", Input{Links: []string{"https://www.example.iq/about"}}, []string{RuleTLD}, false, ""},
		{"nothing", Input{Texts: []string{"Best pizza in Napoli"}, Links: []string{"https://example.com"}}, nil, false, ""},
		{"hashtag written as one word", Input{Texts: []string{"sunset #UmmQasr"}}, []string{"place-basra"}, false, "basra:en:umm qasr"},
		{"a variant: Arabizi", Input{Texts: []string{"7ayakum fe 3iraq"}}, []string{RuleRegion}, true, "iraq:en:3iraq"},
	} {
		r := Default().Check(c.in)
		if !slices.Equal(r.Rules, c.rules) || r.Relevant() != c.relevant {
			t.Errorf("%s: %v %.1f, want %v relevant=%v", c.name, r.Rules, r.Score, c.rules, c.relevant)
		}
		if c.keyword != "" && !slices.Contains(r.KeywordIDs, c.keyword) {
			t.Errorf("%s: keyword IDs %v, want %s", c.name, r.KeywordIDs, c.keyword)
		}
		if len(c.rules) == 0 && r.Proto() != nil {
			t.Errorf("%s: nothing matched but a Relevance", c.name)
		}
	}
}

func TestScoreAddsUp(t *testing.T) {
	r := Default().Check(Input{Texts: []string{"مطعم في البصرة والنجف وكربلاء، العراق — 07701234567"}, Links: []string{"menu.example.iq"}})
	// places 2+1+1 = 4, region 3, phone 3, .iq 2: capped at 10
	if r.Score != MaxScore || !r.Relevant() {
		t.Fatalf("%v %.1f", r.Rules, r.Score)
	}
	p := r.Proto()
	if p.GetScore() != MaxScore || !p.GetRelevant() || len(p.GetMatchedKeywordIds()) == 0 {
		t.Fatalf("%v", p)
	}
}
