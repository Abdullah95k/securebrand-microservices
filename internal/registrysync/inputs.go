package registrysync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/docids"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/registry"
)

// Input is a request variable the active entry doesn't send, which a run
// gave to a candidate because Facebook's bundles declare it for the query.
type Input struct {
	Query string          `json:"query"`
	DocID string          `json:"doc_id"`
	Name  string          `json:"name"`
	Value json.RawMessage `json:"value"`
	// From says where the value comes from: FromPage, FromDefault or
	// FromGuess. Whatever it is, the candidate is promoted only once
	// Facebook answered it.
	From string `json:"from"`
}

const (
	FromPage    = "page"    // a request of the canary page's own carries it
	FromDefault = "default" // the query's module declares it
	FromGuess   = "guess"   // false: a provided variable no page request showed, and nearly all are switches
)

// extend returns tmpl with the variables in declared it lacks, and those
// variables (none: tmpl as it is).
func extend(tmpl json.RawMessage, declared docids.Inputs, values map[string]json.RawMessage) (json.RawMessage, []Input, error) {
	vars, err := decodeVars(tmpl)
	if err != nil {
		return nil, nil, err
	}
	var added []Input
	for name, def := range declared {
		if _, ok := vars[name]; ok {
			continue
		}
		in := Input{Name: name, Value: def, From: FromDefault}
		if v, ok := values[name]; ok {
			in.Value, in.From = v, FromPage
		} else if strings.HasPrefix(name, docids.ProvidedPrefix) && string(def) == "null" {
			in.Value, in.From = json.RawMessage("false"), FromGuess
		}
		vars[name] = in.Value
		added = append(added, in)
	}
	if len(added) == 0 {
		return tmpl, nil, nil
	}
	sort.Slice(added, func(i, j int) bool { return added[i].Name < added[j].Name })
	out, err := json.Marshal(vars)
	return out, added, err
}

// lacks reports whether tmpl leaves out a variable in declared.
func lacks(tmpl json.RawMessage, declared docids.Inputs) bool {
	_, added, err := extend(tmpl, declared, nil)
	return err == nil && len(added) > 0
}

// keepProvided returns tmpl with the provided variables of old it lacks:
// what an earlier run learned about a doc_id the bundles no longer declare.
func keepProvided(tmpl, old json.RawMessage) (json.RawMessage, error) {
	vars, err := decodeVars(tmpl)
	if err != nil {
		return nil, err
	}
	prev, err := decodeVars(old)
	if err != nil {
		return tmpl, nil
	}
	for k, v := range prev {
		if _, ok := vars[k]; !ok && strings.HasPrefix(k, docids.ProvidedPrefix) {
			vars[k] = v
		}
	}
	return json.Marshal(vars)
}

func decodeVars(b json.RawMessage) (map[string]any, error) {
	vars := map[string]any{}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber() // numbers stay as they are
	if err := d.Decode(&vars); err != nil {
		return nil, fmt.Errorf("registry-sync: request inputs: %w", err)
	}
	return vars, nil
}

func sameVars(a, b json.RawMessage) bool {
	x, err1 := decodeVars(a)
	y, err2 := decodeVars(b)
	return err1 == nil && err2 == nil && reflect.DeepEqual(x, y)
}

// refreshCandidates gives every candidate the sync recorded the request
// inputs of its query's active entry, which an import or a manual change may
// have replaced since, and with them the variables Facebook's bundles
// declare for the candidate's doc_id and the active entry doesn't send yet:
// a candidate checked without one of its required variables fails on that
// (1675012, missing_required_variable_value), not on its doc_id. When its
// inputs change, its failures so far are forgotten.
func (s *Sync) refreshCandidates(ctx context.Context, entries []*entry, found docids.Found, rep *Report) error {
	groups := byName(entries)
	for _, e := range sortedEntries(entries) {
		if e.Status != registry.StatusCandidate || e.Source != "bundle" {
			continue
		}
		active := groups[e.Name][0] // byName puts it first
		if active.Status != registry.StatusActive {
			continue
		}
		var want json.RawMessage
		var added []Input
		var err error
		if declared := found.Inputs[e.FriendlyName]; found.IDs[e.FriendlyName] == e.DocID && len(declared) > 0 {
			want, added, err = extend(active.Variables, declared, found.Values)
		} else {
			want, err = keepProvided(active.Variables, e.Variables)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key(e.Name, e.DocID), err)
		}
		for _, in := range added {
			in.Query, in.DocID = e.Name, e.DocID
			rep.Inputs = append(rep.Inputs, in)
		}
		if sameVars(want, e.Variables) {
			continue
		}
		if _, err := s.DB.Exec(ctx, `UPDATE fb_queries SET variables_template = $3, check_failures = 0, updated_at = now()
			WHERE name = $1 AND doc_id = $2 AND status = 'candidate' AND source = 'bundle'`, e.Name, e.DocID, want); err != nil {
			return fmt.Errorf("registry-sync: refresh candidates: %w", err)
		}
		rep.Refreshed = append(rep.Refreshed, key(e.Name, e.DocID))
	}
	return nil
}

// inputsUnknown lists the queries whose doc_id in Facebook's current
// bundles is a candidate that didn't pass, and whose variables no bundle
// declares.
func inputsUnknown(entries []*entry, verdicts map[string]Check, found docids.Found) []string {
	var out []string
	for _, e := range sortedEntries(entries) {
		if e.Status == registry.StatusCandidate && found.IDs[e.FriendlyName] == e.DocID &&
			len(found.Inputs[e.FriendlyName]) == 0 && verdicts[key(e.Name, e.DocID)].Verdict != OK {
			out = append(out, e.Name)
		}
	}
	return out
}

// inputNames lists the variables a run added, for the log.
func inputNames(ins []Input) []string {
	seen := map[string]bool{}
	var out []string
	for _, in := range ins {
		if !seen[in.Name] {
			seen[in.Name] = true
			out = append(out, in.Name)
		}
	}
	sort.Strings(out)
	return out
}
