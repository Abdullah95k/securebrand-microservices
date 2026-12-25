package rawsink

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
)

// Synthetic accounts only.
const (
	testKey    = "test-key"
	erasedID   = "100001234567890" // an erased person
	erasedPage = "100064000000777" // an erased page
	legacyPage = int64(100064000000999)
	otherID    = "100005555555555"
	rep        = "fb:account:erased:00000000000000000000000000000001"
	pageRep    = "fb:account:erased:00000000000000000000000000000002"
)

func testScrubber() *Scrubber {
	key := []byte(testKey)
	s := gdpr.NewSuppression(nil)
	s.AddReplacement(gdpr.AuthorKey(key, erasedID), rep, 0)
	s.AddReplacement(gdpr.RefKey(key, "v:erased.person"), rep, 0)
	s.AddReplacement(gdpr.AuthorKey(key, erasedPage), pageRep, 0)
	s.AddReplacement(gdpr.RefKey(key, "v:erased.page"), pageRep, 0)
	s.Add(nil, legacyPage)
	return &Scrubber{Key: key, Supp: s}
}

func jsonEq(t *testing.T, got []byte, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatal(err)
	}
	gb, _ := json.Marshal(g)
	wb, _ := json.Marshal(w)
	if !bytes.Equal(gb, wb) {
		t.Errorf("got  %s\nwant %s", gb, wb)
	}
}

func TestScrubJSON(t *testing.T) {
	sc := testScrubber()
	for _, tc := range []struct {
		name, in, want string
	}{
		{"the account's object keeps its type and the replacement",
			`{"author":{"__typename":"User","id":"` + erasedID + `","name":"Synthetic Person","url":"https://www.facebook.com/erased.person",
				"profile_picture_depth_0":{"uri":"https://scontent.example/p.jpg"},"is_verified":false}}`,
			`{"author":{"__typename":"User","id":"` + rep + `"}}`},
		{"an object with a name and no type",
			`{"owner":{"id":"` + erasedID + `","name":"Synthetic Person"}}`,
			`{"owner":{"id":"` + rep + `"}}`},
		{"text stays as written, the mention loses the account",
			`{"body":{"text":"hello Synthetic Person","ranges":[{"offset":6,"length":16,
				"entity":{"__typename":"User","id":"` + erasedID + `","url":"https://www.facebook.com/erased.person","short_name":"Synthetic"}}]}}`,
			`{"body":{"text":"hello Synthetic Person","ranges":[{"offset":6,"length":16,"entity":{"__typename":"User","id":"` + rep + `"}}]}}`},
		{"the id anywhere else, as a string or a number",
			`{"actor_id":"` + erasedID + `","owner_id":` + erasedID + `,"ids":["` + erasedID + `","` + otherID + `"]}`,
			`{"actor_id":"` + rep + `","owner_id":"` + rep + `","ids":["` + rep + `","` + otherID + `"]}`},
		{"links to the account",
			`{"a":"https://www.facebook.com/profile.php?id=` + erasedID + `","b":"https://m.facebook.com/erased.person/posts/123",
				"c":"https://www.facebook.com/` + otherID + `","d":"https://www.facebook.com/erased.page/photos/1"}`,
			`{"a":"` + rep + `","b":"` + rep + `","c":"https://www.facebook.com/` + otherID + `","d":"` + pageRep + `"}`},
		{"an erased page keeps its posts",
			`{"data":{"node":{"__typename":"Page","id":"` + erasedPage + `","name":"Synthetic Page","category_name":"News",
				"cover_photo":{"photo":{"image":{"uri":"https://scontent.example/c.jpg"}}},
				"timeline_list_feed_units":{"edges":[{"node":{"post_id":"555","message":{"text":"a post"},
					"actors":[{"__typename":"Page","id":"` + erasedPage + `","name":"Synthetic Page"}]}}]}}}}`,
			`{"data":{"node":{"__typename":"Page","id":"` + pageRep + `",
				"timeline_list_feed_units":{"edges":[{"node":{"post_id":"555","message":{"text":"a post"},
					"actors":[{"__typename":"Page","id":"` + pageRep + `"}]}}]}}}}`},
		{"usernames",
			`{"x":{"username":"Erased.Person","vanity":"someone.else"}}`,
			`{"x":{"username":"` + rep + `","vanity":"someone.else"}}`},
		{"JSON inside a string",
			`{"tracking":"{\"actor_id\":\"` + erasedID + `\",\"n\":1}"}`,
			`{"tracking":"{\"actor_id\":\"` + rep + `\",\"n\":1}"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := Line{Query: "Q", Class: "ok", Body: json.RawMessage(tc.in)}
			if o := sc.Line(&l); o != Rewritten {
				t.Fatalf("outcome %d", o)
			}
			jsonEq(t, l.Body, tc.want)
			if bytes.Contains(l.Body, []byte(erasedID)) || bytes.Contains(l.Body, []byte("erased.person")) {
				t.Errorf("left in: %s", l.Body)
			}
		})
	}
}

// A response naming no erased account is kept byte for byte.
func TestScrubLeavesOthersAlone(t *testing.T) {
	sc := testScrubber()
	in := `{"at":"2026-12-20T10:00:00Z","query":"Q","class":"ok","vars":{"id":"` + otherID + `","count":10},` +
		`"body":{"author":{"__typename":"User","id":"` + otherID + `","name":"Other Person","url":"https://www.facebook.com/other.person"},` +
		`"n":12345678,"t":"<b>&</b>"}}`
	out, o, err := sc.Raw([]byte(in))
	if err != nil || o != Unchanged || string(out) != in {
		t.Fatalf("%d %v %s", o, err, out)
	}
	// Nothing erased: nothing is read.
	empty := &Scrubber{Key: []byte(testKey), Supp: gdpr.NewSuppression(nil)}
	l := Line{Body: json.RawMessage(`{"id":"` + erasedID + `","name":"x"}`)}
	if o := empty.Line(&l); o != Unchanged {
		t.Fatal(o)
	}
}

func TestScrubVarsAndStreams(t *testing.T) {
	sc := testScrubber()
	vars := map[string]any{"id": erasedID, "count": 10, "feedbackID": "ZmVlZGJhY2s6MQ=="}
	l := Line{Vars: vars, Text: "for (;;);" + `{"data":{"a":{"__typename":"User","id":"` + erasedID + `","name":"S"}}}` + "\r\n" +
		`{"label":"x","data":{"b":"` + otherID + `"}}` + "\n"}
	if o := sc.Line(&l); o != Rewritten {
		t.Fatal(o)
	}
	if vars["id"] != erasedID {
		t.Error("the request's own vars were changed")
	}
	if l.Vars["id"] != rep || l.Vars["feedbackID"] != "ZmVlZGJhY2s6MQ==" {
		t.Errorf("vars %v", l.Vars)
	}
	want := "for (;;);" + `{"data":{"a":{"__typename":"User","id":"` + rep + `"}}}` + "\n" + `{"data":{"b":"` + otherID + `"},"label":"x"}`
	if l.Text != want {
		t.Errorf("text\n%s\nwant\n%s", l.Text, want)
	}
}

// An erased person under an ID that isn't on the list (D-127): their object
// is known by its address name or by its picture and display name, and that
// ID goes from the rest of the response, wherever it stands.
func TestScrubPersonUnderANewID(t *testing.T) {
	key := []byte(testKey)
	sc := testScrubber()
	const pic = "https://scontent.example/v/t39.30808-1/one_n.jpg"
	sc.Supp.AddReplacement(gdpr.AuthorKey(key, "pfbid0OnTheList"), rep, 0)
	sc.Supp.AddReplacement(gdpr.HandleKey("Ahmad.Demo"), rep, 0)
	sc.Supp.AddReplacement(gdpr.PictureKey(key, pic, "Ahmad Demo"), rep, 0)
	for _, tc := range []struct{ name, in, want string }{
		{"a code on the list",
			`{"author":{"__typename":"User","id":"pfbid0OnTheList","name":"N"},"actor":"pfbid0OnTheList","link":"https://www.facebook.com/people/N/pfbid0OnTheList/","other":"pfbid0onthelist"}`,
			`{"author":{"__typename":"User","id":"` + rep + `"},"actor":"` + rep + `","link":"` + rep + `","other":"pfbid0onthelist"}`},
		{"the address name, in a link and as a username",
			`{"actor":"pfbid0New","author":{"__typename":"User","id":"pfbid0New","name":"N","url":"https://www.facebook.com/ahmaddemo"},"username":"ahmad.demo"}`,
			`{"actor":"` + rep + `","author":{"__typename":"User","id":"` + rep + `"},"username":"` + rep + `"}`},
		{"the picture and the display name",
			`[{"actor":"` + otherID + `"},{"author":{"__typename":"User","id":"` + otherID + `","name":"Ahmad Demo","profile_picture_depth_0":{"uri":"` + pic + `?x=1"}}}]`,
			`[{"actor":"` + rep + `"},{"author":{"__typename":"User","id":"` + rep + `"}}]`},
		{"the picture with another name",
			`{"author":{"__typename":"User","id":"` + otherID + `","name":"Someone Else","profile_picture_depth_0":{"uri":"` + pic + `"}}}`,
			`{"author":{"__typename":"User","id":"` + otherID + `","name":"Someone Else","profile_picture_depth_0":{"uri":"` + pic + `"}}}`},
	} {
		l := Line{Body: json.RawMessage(tc.in)}
		o := sc.Line(&l)
		jsonEq(t, l.Body, tc.want)
		if (o == Rewritten) != (tc.in != tc.want) {
			t.Errorf("%s: outcome %d", tc.name, o)
		}
	}
	l := Line{Vars: map[string]any{"id": "pfbid0New"}, Text: `{"a":"pfbid0New"}` + "\n" + `{"author":{"id":"pfbid0New","name":"N","url":"https://www.facebook.com/ahmad.demo"}}`}
	if o := sc.Line(&l); o != Rewritten || l.Text != `{"a":"`+rep+`"}`+"\n"+`{"author":{"id":"`+rep+`"}}` {
		t.Errorf("a stream: %d, %s", o, l.Text)
	}
	for name, text := range map[string]string{
		"a code":          `<html><a href="https:\/\/www.facebook.com\/people\/N\/pfbid0OnTheList\/">x</a></html>`,
		"an address name": `<html><script>{"vanity":"ahmaddemo"}</script></html>`,
	} {
		l := Line{Text: text}
		if o := sc.Line(&l); o != Dropped {
			t.Errorf("a page load with %s: outcome %d", name, o)
		}
	}
}

func TestScrubDrops(t *testing.T) {
	sc := testScrubber()
	for name, l := range map[string]Line{
		"a page load naming the account by id":   {Text: `<html><script>{"userID":"` + erasedID + `"}</script></html>`},
		"a page load linking to it":              {Text: `<html><a href="https:\/\/www.facebook.com\/erased.person">x</a></html>`},
		"a page load with its username":          {Text: `<html><script>{"vanity":"erased.page"}</script></html>`},
		"a response naming a page erased before": {Body: json.RawMessage(`{"page":{"id":"100064000000999"}}`)},
		"a page erased before, in the vars":      {Vars: map[string]any{"id": "100064000000999"}, Body: json.RawMessage(`{}`)},
	} {
		if o := sc.Line(&l); o != Dropped {
			t.Errorf("%s: outcome %d", name, o)
		}
	}
	l := Line{Text: `<html><script>{"userID":"` + otherID + `","t":1734690000}</script></html>`}
	if o := sc.Line(&l); o != Unchanged {
		t.Errorf("a page load naming no one: %d", o)
	}
}
