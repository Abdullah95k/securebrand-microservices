package docids

import (
	"encoding/json"
	"fmt"
	"testing"
)

func show(in Inputs) string {
	b, _ := json.Marshal(in)
	return string(b)
}

// A query's module declares its variables: its arguments with their
// defaults, and its provided variables. Other modules' are not its own.
func TestScanInputs(t *testing.T) {
	const pv = ProvidedPrefix
	for _, c := range []struct{ name, js, want string }{
		{"minified module", `__d("AQuery.graphql",["AQuery_facebookRelayOperation"],(function(t,n,r,o,a,i){var e=[{defaultValue:null,kind:"LocalArgument",name:"count"},` +
			`{defaultValue:!1,kind:"LocalArgument",name:"useDefaultActor"},{defaultValue:"TIMELINE",kind:"LocalArgument",name:"feedLocation"},` +
			`{defaultValue:-1,kind:"LocalArgument",name:"first"}];return{params:{providedVariables:{` + pv + `Onerelayprovider:n("One.relayprovider")}}}}),null);` +
			`__d("Other",[],(function(){var x="` + pv + `Tworelayprovider"}),null);`,
			`{"` + pv + `Onerelayprovider":null,"count":null,"feedLocation":"TIMELINE","first":-1,"useDefaultActor":false}`},
		{"parameters module, quoted keys", `__d("AQuery$Parameters",[],(function(){e.exports={"params":{"providedVariables":{"` + pv + `One":{"get":function(){return 1}},"` + pv + `Two":b("Two.relayprovider")}}}}),null);`,
			`{"` + pv + `One":null,"` + pv + `Two":null}`},
		{"fragments and ids declare none", `__d("AQuery_facebookRelayOperation",[],(function(a,b,c,d,e,f){e.exports="123456789"}),null);__d("AQuery.graphql",[],(function(){}),null);`, `null`},
	} {
		out := map[string]Inputs{}
		ScanInputs([]byte(c.js), out)
		if got := show(out["AQuery"]); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, got, c.want)
		}
		if len(out) > 1 {
			t.Errorf("%s: inputs of something else: %v", c.name, out)
		}
	}
}

// Only provided variables and switches are taken from a page's own
// requests: the rest may name the page or the visitor.
func TestOnlySettingsAreTakenFromRequests(t *testing.T) {
	const pv = ProvidedPrefix
	vars := `{"` + pv + `One":true,"` + pv + `Size":"large","` + pv + `Odd":{"id":"7"},"` + pv + `None":null,"flag":false,"userID":"61550000000000","count":3,"cursor":null}`
	want := fmt.Sprint(map[string]string{pv + "One": "true", pv + "Size": `"large"`, "flag": "false"})
	text := func(m map[string]json.RawMessage) string {
		out := map[string]string{}
		for k, v := range m {
			out[k] = string(v)
		}
		return fmt.Sprint(out)
	}

	var f Found
	f.init()
	ScanValues([]byte(`{"variables":{broken} {"queryID":"1","variables":`+vars+`,"x":1}`), f.Values)
	if got := text(f.Values); got != want {
		t.Fatalf("page HTML: %s, want %s", got, want)
	}

	f = Found{}
	f.Request("AQuery", "123456789", json.RawMessage(vars))
	if got := text(f.Values); got != want || f.IDs["AQuery"] != "123456789" {
		t.Fatalf("request: %s %v, want %s", got, f.IDs, want)
	}
	if got := show(f.Inputs["AQuery"]); got != `{"`+pv+`One":null,"`+pv+`Size":null,"flag":null}` {
		t.Fatalf("request's inputs: %s", got)
	}
}
