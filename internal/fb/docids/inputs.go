package docids

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
)

// ProvidedPrefix starts the variables Facebook's web client fills in by
// itself (Relay's provided variables): switches of its own code, with
// nothing about the page or the visitor. A query's list of them changes
// with Facebook's deploys, and a request that leaves one out is refused
// (1675012, missing_required_variable_value).
const ProvidedPrefix = "__relay_internal__pv__"

// Inputs are the variables an operation takes, each with the default its
// module declares (null when it has none).
type Inputs map[string]json.RawMessage

// Found is what pages and their bundles declare.
type Found struct {
	IDs map[string]string // friendly_name -> doc_id
	// Inputs are the variables each operation takes, by friendly_name, for
	// the operations whose module was among the bundles.
	Inputs map[string]Inputs
	// Values are the values of provided variables, and of switches (true or
	// false), in the requests the pages carry for their own first load.
	Values map[string]json.RawMessage
}

func (f *Found) init() {
	if f.IDs == nil {
		f.IDs = map[string]string{}
	}
	if f.Inputs == nil {
		f.Inputs = map[string]Inputs{}
	}
	if f.Values == nil {
		f.Values = map[string]json.RawMessage{}
	}
}

// Request adds what a request the page made itself shows: its doc_id, the
// provided variables and switches it sent, and their values. Its other
// variables may name the page or the visitor, and are left out.
func (f *Found) Request(friendlyName, docID string, variables json.RawMessage) {
	f.init()
	f.IDs[friendlyName] = docID
	var vars map[string]json.RawMessage
	if json.Unmarshal(variables, &vars) != nil {
		return
	}
	in := Inputs{}
	for k, v := range vars {
		if reusable(k, v) {
			in[k] = json.RawMessage("null")
			f.Values[k] = v
		}
	}
	if len(in) > 0 {
		f.Inputs[friendlyName] = in
	}
}

var (
	// The module of a query (X.graphql) or of its parameters
	// (X$Parameters), as Facebook's bundles name them.
	queryModule = regexp.MustCompile(`__d\("([A-Za-z0-9_]+)(?:\.graphql|\$Parameters)"`)
	moduleStart = []byte(`__d("`)
	// A variable of the query: {defaultValue:null,kind:"LocalArgument",name:"count"}.
	localArgument = regexp.MustCompile(`\{\s*"?defaultValue"?\s*:\s*(null|true|false|!0|!1|-?\d+(?:\.\d+)?|"(?:[^"\\]|\\.)*"|\[\s*\])\s*,` +
		`\s*"?kind"?\s*:\s*"LocalArgument"\s*,\s*"?name"?\s*:\s*"([A-Za-z0-9_]+)"\s*\}`)
	// Any provided variable named in a query's module is one of its own.
	providedName = regexp.MustCompile(ProvidedPrefix + `[A-Za-z0-9_]+`)
)

// ScanInputs adds the variables of the operations whose modules are in b
// to out, by friendly_name.
func ScanInputs(b []byte, out map[string]Inputs) {
	for _, m := range queryModule.FindAllSubmatchIndex(b, -1) {
		name, body := string(b[m[2]:m[3]]), b[m[1]:]
		if end := bytes.Index(body, moduleStart); end >= 0 {
			body = body[:end]
		}
		in := Inputs{}
		for _, a := range localArgument.FindAllSubmatch(body, -1) {
			in[string(a[2])] = literal(a[1])
		}
		for _, p := range providedName.FindAll(body, -1) {
			if _, ok := in[string(p)]; !ok {
				in[string(p)] = json.RawMessage("null")
			}
		}
		if len(in) == 0 {
			continue
		}
		if out[name] == nil {
			out[name] = in
			continue
		}
		for k, v := range in {
			out[name][k] = v
		}
	}
}

// literal is a minified JavaScript literal as JSON.
func literal(b []byte) json.RawMessage {
	switch string(b) {
	case "!0":
		return json.RawMessage("true")
	case "!1":
		return json.RawMessage("false")
	}
	if !json.Valid(b) { // a string with a JavaScript-only escape
		return json.RawMessage("null")
	}
	return append(json.RawMessage(nil), b...)
}

var variablesKey = []byte(`"variables":{`)

// ScanValues adds to out the values of provided variables and switches in
// the requests a page's HTML carries: Facebook sends the first requests of a
// page with it, their variables beside them.
func ScanValues(html []byte, out map[string]json.RawMessage) {
	for {
		i := bytes.Index(html, variablesKey)
		if i < 0 {
			return
		}
		html = html[i+len(variablesKey)-1:]
		var vars map[string]json.RawMessage
		if json.NewDecoder(bytes.NewReader(html)).Decode(&vars) != nil {
			continue
		}
		for k, v := range vars {
			if reusable(k, v) {
				out[k] = v
			}
		}
	}
}

// reusable reports whether a variable seen in one request can be sent in
// another: a switch, or a short plain value of a provided variable.
func reusable(name string, v json.RawMessage) bool {
	switch s := string(v); {
	case s == "true" || s == "false":
		return true
	case !strings.HasPrefix(name, ProvidedPrefix) || s == "null":
		return false
	default:
		return len(s) <= 64 && s[0] != '{' && s[0] != '['
	}
}
