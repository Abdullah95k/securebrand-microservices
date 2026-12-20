package discovery

import (
	"fmt"
	"sort"

	"gopkg.in/yaml.v3"

	"github.com/abdullah95k/securebrand-microservices/configs"
)

// SeedKeyword is one keyword of a seed file.
type SeedKeyword struct {
	Term     string
	Language string
	Group    string
	Enabled  bool
	// KeywordID is the keyword's contracts.KeywordID when a source gave
	// one (the keyword table's keyword_id); "" = made from the fields.
	KeywordID string
}

// seedFile is configs/discovery/*.yaml: groups of terms by language,
// `off` ones loaded disabled.
type seedFile struct {
	Groups []seedGroup `yaml:"groups"`
}

type seedGroup struct {
	Name  string              `yaml:"name"`
	Terms map[string][]string `yaml:"terms"`
	Off   map[string][]string `yaml:"off"`
}

// ParseSeed reads seed files, in order. A spelling that folds to one
// already listed in the same language (Normalize) is kept once, in its
// first group, enabled if any listing of it is.
func ParseSeed(files ...[]byte) ([]SeedKeyword, error) {
	var groups []seedGroup
	for _, b := range files {
		var f seedFile
		if err := yaml.Unmarshal(b, &f); err != nil {
			return nil, fmt.Errorf("discovery: seed: %w", err)
		}
		groups = append(groups, f.Groups...)
	}
	var out []SeedKeyword
	seen := map[[2]string]int{}
	add := func(group, lang, term string, enabled bool) error {
		if !Languages[lang] {
			return fmt.Errorf("discovery: seed group %q: unknown language %q (en, ar, ckb or kmr)", group, lang)
		}
		n := Normalize(term)
		if n == "" {
			return fmt.Errorf("discovery: seed group %q: empty %s term", group, lang)
		}
		k := [2]string{n, lang}
		if i, ok := seen[k]; ok {
			out[i].Enabled = out[i].Enabled || enabled
			return nil
		}
		seen[k] = len(out)
		out = append(out, SeedKeyword{Term: term, Language: lang, Group: group, Enabled: enabled})
		return nil
	}
	for _, g := range groups {
		if g.Name == "" {
			return nil, fmt.Errorf("discovery: seed group without a name")
		}
		for _, set := range []struct {
			terms   map[string][]string
			enabled bool
		}{{g.Terms, true}, {g.Off, false}} {
			langs := make([]string, 0, len(set.terms))
			for l := range set.terms {
				langs = append(langs, l)
			}
			sort.Strings(langs)
			for _, l := range langs {
				for _, t := range set.terms[l] {
					if err := add(g.Name, l, t, set.enabled); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	return out, nil
}

// IraqSeed is the embedded Iraq seed (configs/discovery/iraq.yaml) and its
// plain variants list (variants.yaml): more spellings of the same places,
// until analysis provides keyword expansions.
func IraqSeed() ([]SeedKeyword, error) {
	var files [][]byte
	for _, f := range []string{"discovery/iraq.yaml", "discovery/variants.yaml"} {
		b, err := configs.FS.ReadFile(f)
		if err != nil {
			return nil, err
		}
		files = append(files, b)
	}
	return ParseSeed(files...)
}
