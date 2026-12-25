package rawsink

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
)

// Scrubber cleans raw responses of erased accounts (D-098):
//
//   - an erased account's object (an "id" with a "__typename" or a "name")
//     keeps its type, its replacement ID and the lists it holds (a page's
//     posts, which are content), and loses the rest: name, username, link,
//     pictures;
//   - its id anywhere else, and a link to it, becomes its replacement ID;
//   - text stays as written;
//   - a response naming a page erased before D-098 (whose content was
//     deleted) is dropped, and so is a page load (HTML) naming an erased
//     account, which has no structure to rewrite.
//
// Accounts are found by keyed hash: each id, username and facebook.com link
// in a response is hashed (gdpr.AuthorKey, gdpr.RefKeys) and looked up in
// the suppression set. Nothing about an erased account is kept in plain
// form, here or in the set. An erased person's object under an ID that isn't
// in the set (D-127) is known by its address name, or by its picture and
// display name together; that ID then counts as erased all through the
// response.
type Scrubber struct {
	Key  []byte
	Supp *gdpr.Suppression
}

// Outcome is what cleaning did to a response.
type Outcome int

const (
	Unchanged Outcome = iota
	Rewritten
	Dropped
)

// Line cleans one captured response in place.
func (s *Scrubber) Line(l *Line) Outcome {
	if s == nil || s.Supp.Empty() {
		return Unchanged
	}
	p := &pass{s: s, cache: map[string]found{}}
	var doc any
	isDoc := len(l.Body) > 0 && decodeOne(l.Body, &doc) == nil
	if isDoc {
		p.people(doc)
	}
	if len(l.Vars) > 0 {
		// A copy: at capture the map is the request's own.
		var vars map[string]any
		if b, err := json.Marshal(l.Vars); err == nil && decodeOne(b, &vars) == nil {
			if p.sub(func() {
				for k, v := range vars {
					vars[k] = p.walk(v)
				}
			}) {
				l.Vars = vars
			}
		}
	}
	if isDoc {
		if p.sub(func() { doc = p.walk(doc) }) {
			l.Body = encode(doc)
		}
	}
	if l.Text != "" {
		l.Text = p.text(l.Text)
	}
	switch {
	case p.drop:
		return Dropped
	case p.changed:
		return Rewritten
	}
	return Unchanged
}

// Raw cleans one stored line (a JSON Line). out is b itself unless the
// line was rewritten.
func (s *Scrubber) Raw(b []byte) (out []byte, o Outcome, err error) {
	var l Line
	if err := decodeOne(b, &l); err != nil {
		return b, Unchanged, err
	}
	if o = s.Line(&l); o != Rewritten {
		return b, o, nil
	}
	out, err = json.Marshal(l)
	if err != nil {
		return b, Unchanged, err
	}
	return out, o, nil
}

// found is what an id or reference resolved to: the replacement ID of an
// erased account, or drop for a page erased before D-098.
type found struct {
	rep  string
	drop bool
}

// pass cleans one response.
type pass struct {
	s       *Scrubber
	cache   map[string]found
	changed bool
	drop    bool
}

// sub runs f and reports whether it changed anything.
func (p *pass) sub(f func()) bool {
	before := p.changed
	p.changed = false
	f()
	c := p.changed
	p.changed = before || c
	return c
}

// ref resolves an account reference ("id:<n>", "id:<code>" or "v:<name>").
func (p *pass) ref(ref string) string {
	if ref == "" {
		return ""
	}
	f, ok := p.cache[ref]
	if !ok {
		if id, isID := strings.CutPrefix(ref, "id:"); isID {
			n, _ := strconv.ParseInt(id, 10, 64)
			f.drop = p.s.Supp.PageSuppressed(n)
		}
		if !f.drop {
			f.rep = p.s.replacement(gdpr.RefKeys(p.s.Key, ref)...)
		}
		p.cache[ref] = f
	}
	if f.drop {
		p.drop = true
	}
	return f.rep
}

// replacement is the replacement ID of the first key that is on the list.
func (s *Scrubber) replacement(keys ...[]byte) string {
	for _, k := range keys {
		if rep := s.Supp.Replacement(k); rep != "" {
			return rep
		}
	}
	return ""
}

// id resolves an account's id: digits, or a code as commenters have.
func (p *pass) id(s string) string {
	if len(s) < 5 {
		return ""
	}
	if code := fbref.Code(s); code != "" {
		return p.ref(code)
	}
	return p.ref(fbref.ID(s))
}

// people goes through a response for the objects of erased people under an
// ID that isn't on the list, and takes that ID for theirs.
func (p *pass) people(v any) {
	switch t := v.(type) {
	case map[string]any:
		if id, ok := t["id"].(string); ok && id != "" && p.idOf(id) == "" {
			if rep := p.person(t); rep != "" {
				p.cache["id:"+id] = found{rep: rep}
			}
		}
		for _, e := range t {
			p.people(e)
		}
	case []any:
		for _, e := range t {
			p.people(e)
		}
	}
}

// linkKeys hold an account's own link.
var linkKeys = []string{"url", "profile_url", "uri"}

// person resolves an account's object by what it says besides the id: its
// address name, or its picture with its display name.
func (p *pass) person(m map[string]any) string {
	name, named := m["name"].(string)
	if !named {
		return ""
	}
	for _, k := range linkKeys {
		if link, ok := m[k].(string); ok {
			if rep := p.s.replacement(gdpr.HandleKey(fbref.AddressName(link))); rep != "" {
				return rep
			}
		}
	}
	for k, v := range m {
		if pic, ok := v.(map[string]any); ok && strings.HasPrefix(k, "profile_pic") {
			if link, ok := pic["uri"].(string); ok {
				if rep := p.s.replacement(gdpr.PictureKey(p.s.Key, link, name)); rep != "" {
					return rep
				}
			}
		}
	}
	return ""
}

// link resolves a facebook.com link to an account (its profile or page, or
// one of its posts or photos).
func (p *pass) link(s string) string {
	if len(s) > 2048 || strings.ContainsAny(s, " \t\n") {
		return ""
	}
	l := strings.ToLower(s)
	if !strings.Contains(l, "facebook.com") && !strings.Contains(l, "fb.com") {
		return ""
	}
	if rep := p.ref(fbref.URL(s)); rep != "" {
		return rep
	}
	for _, code := range fbref.CodesIn(s) {
		if rep := p.ref(code); rep != "" {
			return rep
		}
	}
	return ""
}

// walk cleans a decoded JSON value, returning what replaces it.
func (p *pass) walk(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return p.object(t)
	case []any:
		for i, e := range t {
			t[i] = p.walk(e)
		}
		return t
	case string:
		return p.str(t)
	case json.Number:
		return p.number(t.String(), v)
	case int:
		return p.number(strconv.Itoa(t), v)
	case int64:
		return p.number(strconv.FormatInt(t, 10), v)
	case float64:
		if t == math.Trunc(t) && math.Abs(t) < 1<<53 {
			return p.number(strconv.FormatFloat(t, 'f', -1, 64), v)
		}
	}
	return v
}

func (p *pass) number(s string, v any) any {
	if rep := p.id(s); rep != "" {
		p.changed = true
		return rep
	}
	return v
}

func (p *pass) str(s string) any {
	if rep := p.id(s); rep != "" {
		p.changed = true
		return rep
	}
	if rep := p.link(s); rep != "" {
		p.changed = true
		return rep
	}
	// JSON written inside a string (tracking data and the like).
	if len(s) > 1 && (s[0] == '{' || s[0] == '[') {
		var doc any
		if decodeOne([]byte(s), &doc) == nil {
			if p.sub(func() { doc = p.walk(doc) }) {
				return string(encode(doc))
			}
		}
	}
	return s
}

// usernameKeys hold an account's username.
var usernameKeys = map[string]bool{"username": true, "vanity": true}

func (p *pass) object(m map[string]any) any {
	rep := p.idOf(m["id"])
	if rep == "" {
		rep = p.person(m)
	}
	if rep != "" {
		typ, typed := m["__typename"]
		if _, named := m["name"]; typed || named {
			p.changed = true
			out := map[string]any{"id": rep}
			if typed {
				out["__typename"] = typ
			}
			for k, v := range m {
				if connection(v) {
					out[k] = p.walk(v)
				}
			}
			return out
		}
	}
	for k, v := range m {
		if s, ok := v.(string); ok && usernameKeys[k] {
			if rep := p.ref(fbref.Vanity(s)); rep != "" {
				p.changed = true
				m[k] = rep
				continue
			}
		}
		m[k] = p.walk(v)
	}
	return m
}

func (p *pass) idOf(v any) string {
	switch t := v.(type) {
	case string:
		return p.id(t)
	case json.Number:
		return p.id(t.String())
	}
	return ""
}

// connection reports whether v is a list an account holds (its posts,
// comments): an object with edges or nodes.
func connection(v any) bool {
	m, ok := v.(map[string]any)
	if !ok {
		return false
	}
	_, edges := m["edges"]
	_, nodes := m["nodes"]
	return edges || nodes
}

const forGuard = "for (;;);"

// text cleans a response that is not one JSON document: JSON documents one
// after another (a streamed response, maybe after "for (;;);"), cleaned
// like any JSON; or a page load (HTML), dropped if it names an erased
// account anywhere.
func (p *pass) text(s string) string {
	body := strings.TrimSpace(s)
	guarded := strings.HasPrefix(body, forGuard)
	body = strings.TrimPrefix(body, forGuard)
	if docs, ok := decodeAll(body); ok {
		p.people(docs)
		if !p.sub(func() {
			for i := range docs {
				docs[i] = p.walk(docs[i])
			}
		}) {
			return s
		}
		var out strings.Builder
		if guarded {
			out.WriteString(forGuard)
		}
		for i, d := range docs {
			if i > 0 {
				out.WriteByte('\n')
			}
			out.Write(encode(d))
		}
		return out.String()
	}
	if p.names(s) {
		p.drop = true
	}
	return s
}

var (
	digitRun   = regexp.MustCompile(`\d{5,}`)
	usernameRe = regexp.MustCompile(`"(?:username|vanity)":"([A-Za-z0-9._-]+)"`)
)

// names reports whether text names an erased account (or a page erased
// before D-098): an id, a link or a username anywhere in it.
func (p *pass) names(text string) bool {
	text = strings.ReplaceAll(text, `\/`, "/")
	for _, m := range digitRun.FindAllString(text, -1) {
		if p.id(m) != "" || p.drop {
			return true
		}
	}
	for _, ref := range append(fbref.InText(text), fbref.CodesIn(text)...) {
		if p.ref(ref) != "" || p.drop {
			return true
		}
	}
	for _, m := range usernameRe.FindAllStringSubmatch(text, -1) {
		if p.ref(fbref.Vanity(m[1])) != "" {
			return true
		}
	}
	return p.drop
}

// decodeOne decodes exactly one JSON value, numbers kept as written.
func decodeOne(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return err
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return errors.New("rawsink: more than one JSON value")
	}
	return nil
}

// decodeAll decodes one or more JSON documents written one after another.
func decodeAll(s string) ([]any, bool) {
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	var docs []any
	for {
		var v any
		err := d.Decode(&v)
		if errors.Is(err, io.EOF) {
			return docs, len(docs) > 0
		}
		if err != nil {
			return nil, false
		}
		docs = append(docs, v)
	}
}

// encode writes v as compact JSON, leaving <, > and & as they are.
func encode(v any) []byte {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	_ = e.Encode(v)
	return bytes.TrimRight(b.Bytes(), "\n")
}
