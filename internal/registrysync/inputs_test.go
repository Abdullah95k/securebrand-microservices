package registrysync_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/browser"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/registry"
	"github.com/abdullah95k/securebrand-microservices/internal/registrysync"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

const (
	timelineQuery = "ProfileCometTimelineFeedRefetchQuery"
	commentsQuery = "CommentsListComponentsPaginationQuery"
	newSwitch     = "__relay_internal__pv__FakeNewSwitchrelayprovider"
	hiddenSwitch  = "__relay_internal__pv__FakeHiddenSwitchrelayprovider"
)

// variable is the value name has in the active entry of query ("" = none).
func (f *fixture) variable(query, name string) string {
	f.t.Helper()
	var v *string
	if err := f.s.DB.QueryRow(context.Background(), `SELECT (variables_template -> $2)::text FROM fb_queries
		WHERE name = $1 AND status = 'active'`, query, name).Scan(&v); err != nil {
		f.t.Fatal(err)
	}
	if v == nil {
		return ""
	}
	return *v
}

func added(rep registrysync.Report, query string) []registrysync.Input {
	var out []registrysync.Input
	for _, in := range rep.Inputs {
		if in.Query == query {
			out = append(out, in)
		}
	}
	return out
}

// Facebook's new timeline and comment queries need a variable the current
// ones don't know: their old template fails with
// missing_required_variable_value. The bundle names the variable, the page's
// own first request its value, and one run promotes them with it.
func TestSyncAddsVariablesANewQueryRequires(t *testing.T) {
	f := start(t, fakefb.Faults{}, nil)
	f.fake.Require(timelineQuery, newSwitch, true)
	f.fake.Require(commentsQuery, hiddenSwitch, nil) // no page request shows its value
	rotated := f.rotate()

	rep := f.run()
	if rep.Status != registrysync.StatusOK || len(rep.Promoted) != len(f.seed.Queries) {
		t.Fatalf("not promoted: %+v", rep)
	}
	in := added(rep, "timeline")
	if len(in) != 1 || in[0].Name != newSwitch || in[0].DocID != rotated[timelineQuery] ||
		string(in[0].Value) != "true" || in[0].From != registrysync.FromPage {
		t.Fatalf("timeline's added variables: %+v", in)
	}
	// The fake's module also declares a plain "count", which goes with its
	// default.
	in = added(rep, "comments_newest")
	if len(in) != 2 || in[0].Name != hiddenSwitch || string(in[0].Value) != "false" || in[0].From != registrysync.FromGuess ||
		in[1].Name != "count" || string(in[1].Value) != "null" || in[1].From != registrysync.FromDefault {
		t.Fatalf("comments' added variables: %+v", in)
	}
	if got := f.variable("timeline", newSwitch); got != "true" {
		t.Fatalf("the active timeline entry sends %q", got)
	}
	if got := f.variable("timeline", "feedLocation"); got != `"TIMELINE"` {
		t.Fatalf("the rest of the template is lost: feedLocation %q", got)
	}
	// The report is kept with the run.
	var kept int
	if err := f.s.DB.QueryRow(context.Background(), `SELECT count(*) FROM registry_sync_runs
		WHERE report::text LIKE '%' || $1 || '%'`, newSwitch).Scan(&kept); err != nil || kept != 1 {
		t.Fatalf("runs naming the variable: %d %v", kept, err)
	}

	if rep = f.run(); rep.Status != registrysync.StatusOK || len(rep.Inputs) != 0 || len(rep.Candidates) != 0 || len(rep.Refreshed) != 0 {
		t.Fatalf("steady state: %+v", rep)
	}
}

// A doc_id earlier runs retired, because they checked it without the
// variable, is checked again as soon as the variable is known, not only
// after registry_sync.recheck_retired.
func TestSyncRechecksRetiredWithoutItsVariable(t *testing.T) {
	f := start(t, fakefb.Faults{}, func(c *config.Config) { c.RegistrySync.RecheckRetired = 30 * 24 * time.Hour })
	f.fake.Require(timelineQuery, newSwitch, true)
	next := f.rotate()[timelineQuery]
	if _, err := f.s.DB.Exec(context.Background(), `INSERT INTO fb_queries (name, doc_id, friendly_name, variables_template, parser,
			parser_version, status, priority, source, check_failures, last_checked_at)
		SELECT name, $1, friendly_name, variables_template, parser, parser_version, 'retired', priority, 'bundle', 5, now()
		FROM fb_queries WHERE name = 'timeline' AND status = 'active'`, next); err != nil {
		t.Fatal(err)
	}
	rep := f.run()
	if f.rows()["timeline/"+next] != registry.StatusActive || f.variable("timeline", newSwitch) != "true" {
		t.Fatalf("not promoted: %+v", rep)
	}
}

// When no bundle the sync reads declares a new query's variables, the run
// says which queries were checked blind, and why the check failed.
func TestSyncReportsQueriesWithUnknownInputs(t *testing.T) {
	f := start(t, fakefb.Faults{}, nil)
	f.fake.Require(timelineQuery, newSwitch, true)
	f.fake.HideInputs(timelineQuery)
	next := f.rotate()[timelineQuery]
	rep := f.run()
	if !contains(rep.InputsUnknown, "timeline") || len(added(rep, "timeline")) != 0 || !contains(rep.Failing, "timeline") {
		t.Fatalf("want timeline reported: %+v", rep)
	}
	if v := verdicts(rep)["timeline/"+next]; v == registrysync.OK || f.rows()["timeline/"+next] != registry.StatusCandidate {
		t.Fatalf("candidate: %s %+v", v, rep.Checks)
	}

	// The variable is then given by hand to the active entry: the candidate
	// takes it, and is promoted.
	if _, err := f.s.DB.Exec(context.Background(), `UPDATE fb_queries SET variables_template = variables_template || $1::jsonb
		WHERE name = 'timeline' AND status = 'active'`, json.RawMessage(`{"`+newSwitch+`": true}`)); err != nil {
		t.Fatal(err)
	}
	if rep = f.run(); f.rows()["timeline/"+next] != registry.StatusActive {
		t.Fatalf("not promoted with the variable: %+v", rep)
	}
}

// A page rendered in a browser shows its own request's variables, for a
// query the bundles don't declare.
func TestSyncTakesVariablesFromARenderedRequest(t *testing.T) {
	if _, err := browser.FindBinary(""); err != nil {
		t.Skip(err)
	}
	testenv.Chromium(t)
	f := start(t, fakefb.Faults{}, func(c *config.Config) {
		c.FB.Browser.Enabled = true
		c.FB.Browser.Timeout = time.Minute
	})
	f.fake.Require(timelineQuery, newSwitch, true)
	next := f.rotate()[timelineQuery]
	f.fake.OmitFromBundle(timelineQuery)
	rep := f.run()
	if f.rows()["timeline/"+next] != registry.StatusActive || f.variable("timeline", newSwitch) != "true" {
		t.Fatalf("not promoted: %+v", rep)
	}
}
