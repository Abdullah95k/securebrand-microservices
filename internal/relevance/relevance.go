// Package relevance is fbs's Iraq filter: whether a page, a bio, a post or
// a comment points to Iraq, as the contract's Relevance (matched rules,
// matched keyword IDs and a score). It decides nothing on its own: a low
// score keeps an account, which is crawled and checked after the others.
//
// Rules, as the contract names them:
//
//	phone-964   an Iraqi phone number (+964, 00964, or a mobile 07[5-9]x xxx xxxx)
//	region-IQ   Iraq named (the "iraq" group of the keyword list)
//	place-<g>   a governorate, city or the Kurdistan Region (any other group)
//	tld-iq      a link to an .iq site
//	lang-ckb    Sorani Kurdish (letters only Sorani uses)
//	dialect-iq  Iraqi Arabic words (ماكو, شلونك, هسه, ...)
//
// Place and region matches carry the keyword IDs of the shared keyword
// list (contracts.KeywordID, from configs/discovery/iraq.yaml), and of the
// variants analysis adds to those groups (Refresh).
package relevance

import (
	"context"
	"log/slog"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	contracts "github.com/abdullah95k/securebrand-contracts"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/discovery"
)

// Rule names (the contract's matched_rules).
const (
	RulePhone   = "phone-964"
	RuleRegion  = "region-IQ"
	RuleTLD     = "tld-iq"
	RuleSorani  = "lang-ckb"
	RuleDialect = "dialect-iq"
	placePrefix = "place-"
)

// Threshold is the score from which a match is relevant: one strong signal
// (a phone number, Iraq named), or a place with any other.
const Threshold = 3.0

// MaxScore bounds a score.
const MaxScore = 10.0

// Weights of each signal; places add 2 for the first and 1 for each other,
// up to 4.
const (
	wPhone   = 3.0
	wRegion  = 3.0
	wTLD     = 2.0
	wSorani  = 1.5
	wDialect = 1.5
	wPlace   = 2.0
	wPlaceN  = 1.0
	maxPlace = 4.0
)

// Result is what a check found.
type Result struct {
	Rules      []string // sorted
	KeywordIDs []string // sorted
	Score      float64
}

// Relevant reports whether the score reaches Threshold.
func (r Result) Relevant() bool { return r.Score >= Threshold }

// Proto is the contract's Relevance: nil when nothing matched (unknown,
// not "not relevant").
func (r Result) Proto() *contentv1.Relevance {
	if len(r.Rules) == 0 {
		return nil
	}
	rel, s := r.Relevant(), r.Score
	return &contentv1.Relevance{Relevant: &rel, MatchedRules: r.Rules, MatchedKeywordIds: r.KeywordIDs, Score: &s}
}

// Input is what a check reads.
type Input struct {
	Texts []string // names, bios, addresses, posts, comments
	Links []string // websites and links
}

// term is one spelling of the keyword list.
type term struct {
	group, id, folded string
	latin             bool
}

// Matcher checks text against the keyword list.
type Matcher struct{ terms []term }

// New builds a matcher from the keyword list's enabled spellings (the
// disabled ones are common words: they would match unrelated text). A
// keyword listed twice (the seed, and the keyword table) counts once.
func New(seed []discovery.SeedKeyword) *Matcher {
	m := &Matcher{}
	seen := map[[3]string]bool{}
	add := func(group, id, folded string) {
		if seen[[3]string{group, id, folded}] {
			return
		}
		seen[[3]string{group, id, folded}] = true
		m.terms = append(m.terms, term{group: group, id: id, folded: folded, latin: isLatin(folded)})
	}
	for _, k := range seed {
		if !k.Enabled {
			continue
		}
		f := discovery.Normalize(k.Term)
		if f == "" {
			continue
		}
		id := k.KeywordID
		if id == "" {
			id = contracts.KeywordID(k.Group, k.Language, k.Term)
		}
		add(k.Group, id, f)
		if j := discovery.Joined(f); j != "" { // #UmmQasr, under Umm Qasr's ID
			add(k.Group, id, j)
		}
	}
	return m
}

// seed is the embedded Iraq list.
var seed = sync.OnceValue(func() []discovery.SeedKeyword {
	s, err := discovery.IraqSeed()
	if err != nil {
		panic("relevance: the embedded keyword list: " + err.Error()) // tests read the same file
	}
	return s
})

var current atomic.Pointer[Matcher]

// Default is the matcher in use: the embedded Iraq list, plus what the
// last Refresh added.
func Default() *Matcher {
	if m := current.Load(); m != nil {
		return m
	}
	current.CompareAndSwap(nil, New(seed()))
	return current.Load()
}

// Refresh rebuilds Default from the embedded list plus the enabled
// keywords the keyword table holds in its groups (analysis's variants and
// new keywords, the shared list), and returns how many it added. A
// keyword stored under the contract's form of a group's name
// (contracts.KeywordGroup: salah-al-din) counts in that group
// (salah_al_din), so its rule stays place-salah_al_din.
func Refresh(ctx context.Context, db discovery.DB) (int, error) {
	base := seed()
	names := map[string]string{}
	for _, k := range base {
		names[k.Group] = k.Group
		names[contracts.KeywordGroup(k.Group)] = k.Group
	}
	groups := make([]string, 0, len(names))
	for g := range names {
		groups = append(groups, g)
	}
	sort.Strings(groups)
	extra, err := discovery.EnabledInGroups(ctx, db, groups)
	if err != nil {
		return 0, err
	}
	all := append(base[:len(base):len(base)], extra...)
	for i := len(base); i < len(all); i++ {
		all[i].Group = names[all[i].Group]
	}
	current.Store(New(all))
	return len(extra), nil
}

// Keep refreshes Default now and every interval until ctx ends. A failed
// refresh keeps the matcher in use.
func Keep(ctx context.Context, db discovery.DB, interval time.Duration) error {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if _, err := Refresh(ctx, db); err != nil && ctx.Err() == nil {
			slog.Warn("relevance: refresh", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Check scores an input.
func (m *Matcher) Check(in Input) Result {
	rules := map[string]bool{}
	ids := map[string]bool{}
	places := 0
	for _, raw := range in.Texts {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		text := discovery.Normalize(raw)
		for _, t := range m.terms {
			if !contains(text, t.folded, t.latin) {
				continue
			}
			ids[t.id] = true
			r := placePrefix + t.group
			if t.group == "iraq" {
				r = RuleRegion
			}
			if !rules[r] && r != RuleRegion {
				places++
			}
			rules[r] = true
		}
		if iraqiPhone(text) {
			rules[RulePhone] = true
		}
		if sorani(raw) {
			rules[RuleSorani] = true
		}
		if dialect(text) {
			rules[RuleDialect] = true
		}
	}
	for _, l := range in.Links {
		if iqSite(l) {
			rules[RuleTLD] = true
		}
	}
	var res Result
	for r := range rules {
		res.Rules = append(res.Rules, r)
	}
	for id := range ids {
		res.KeywordIDs = append(res.KeywordIDs, id)
	}
	sort.Strings(res.Rules)
	sort.Strings(res.KeywordIDs)
	score := 0.0
	if places > 0 {
		score += min(wPlace+wPlaceN*float64(places-1), maxPlace)
	}
	for r, w := range map[string]float64{RulePhone: wPhone, RuleRegion: wRegion, RuleTLD: wTLD, RuleSorani: wSorani, RuleDialect: wDialect} {
		if rules[r] {
			score += w
		}
	}
	res.Score = min(score, MaxScore)
	return res
}

// Text scores free text with the default list.
func Text(texts ...string) Result { return Default().Check(Input{Texts: texts}) }

func isLatin(s string) bool {
	for _, r := range s {
		if r > unicode.MaxASCII {
			return false
		}
	}
	return true
}

// arabicPrefixes may be attached to an Arabic-script word: and, with, for,
// so, like (وبغداد, لبغداد).
const arabicPrefixes = "وبلفک"

// contains reports whether folded text holds the folded term as a word: a
// Latin term between word boundaries (Kut is not in Kutch); an
// Arabic-script term at a word's start or after at most two attached
// prefixes, any ending (بغدادي).
func contains(text, t string, latin bool) bool {
	for i := 0; ; {
		j := strings.Index(text[i:], t)
		if j < 0 {
			return false
		}
		start, end := i+j, i+j+len(t)
		if latin {
			if boundaryBefore(text, start) && (end == len(text) || !isWordRune(firstRune(text[end:]))) {
				return true
			}
		} else if arabicStart(text, start) {
			return true
		}
		i = start + 1
		for i < len(text) && !utf8Start(text[i]) {
			i++
		}
	}
}

func boundaryBefore(text string, at int) bool {
	return at == 0 || !isWordRune(lastRune(text[:at]))
}

// arabicStart: the match begins a word, or only one or two attached
// prefixes come before it in its word.
func arabicStart(text string, at int) bool {
	before := []rune(text[:at])
	n := 0
	for k := len(before) - 1; k >= 0 && isWordRune(before[k]); k-- {
		if n == 2 || !strings.ContainsRune(arabicPrefixes, before[k]) {
			return false
		}
		n++
	}
	return true
}

func isWordRune(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }

func firstRune(s string) rune {
	for _, r := range s {
		return r
	}
	return 0
}

func lastRune(s string) rune {
	r := []rune(s)
	if len(r) == 0 {
		return 0
	}
	return r[len(r)-1]
}

func utf8Start(b byte) bool { return b&0xC0 != 0x80 }

// phoneRun is a run of digits a phone number may be written as.
var phoneRun = regexp.MustCompile(`\+?\d[\d \-.()/]{7,20}\d`)

// iraqiPhone finds an Iraqi number in folded text (digits already ASCII).
func iraqiPhone(text string) bool {
	for _, run := range phoneRun.FindAllString(text, -1) {
		var b strings.Builder
		for i, r := range run {
			if r >= '0' && r <= '9' || (r == '+' && i == 0) {
				b.WriteRune(r)
			}
		}
		d := b.String()
		switch {
		case strings.HasPrefix(d, "+964"), strings.HasPrefix(d, "00964"):
			return true
		case strings.HasPrefix(d, "9647") && len(d) == 13:
			return true
		case len(d) == 11 && strings.HasPrefix(d, "07") && d[2] >= '5' && d[2] <= '9':
			return true
		}
	}
	return false
}

// soraniLetters are letters Sorani writes and Arabic and Persian don't:
// ڕ ڵ ێ ۆ ە.
var soraniLetters = map[rune]bool{0x0695: true, 0x06B5: true, 0x06CE: true, 0x06C6: true, 0x06D5: true}

// sorani: at least three of them (one could be a borrowed name).
func sorani(raw string) bool {
	n := 0
	for _, r := range raw {
		if soraniLetters[r] {
			if n++; n >= 3 {
				return true
			}
		}
	}
	return false
}

// dialectWords are Iraqi Arabic words other dialects don't use, folded as
// Normalize folds text.
var dialectWords = func() []string {
	var out []string
	for _, w := range []string{"ماكو", "اكو", "شكو", "شلونك", "شلونكم", "شلونچ", "هسه", "هسة", "شكد", "شگد", "اغاتي", "گلبي", "چان"} {
		out = append(out, discovery.Normalize(w))
	}
	return out
}()

// dialect: an Iraqi word standing alone.
func dialect(text string) bool {
	for _, w := range strings.FieldsFunc(text, func(r rune) bool { return !isWordRune(r) }) {
		for _, d := range dialectWords {
			if w == d {
				return true
			}
		}
	}
	return false
}

// iqSite: a link to an .iq domain.
func iqSite(raw string) bool {
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	return err == nil && strings.HasSuffix(strings.ToLower(u.Hostname()), ".iq")
}

// Page scores what a page says about itself: its name, bio, categories,
// address and phone, websites and links.
func Page(p *fbv1.Page) Result {
	in := Input{Texts: append([]string{p.GetName(), p.GetIntro(), p.GetContact()["address"], p.GetContact()["phone"]},
		p.GetCategories()...), Links: append([]string{p.GetContact()["website"]}, p.GetWebsites()...)}
	for _, l := range p.GetSocialLinks() {
		in.Links = append(in.Links, l.GetUrl())
	}
	return Default().Check(in)
}
