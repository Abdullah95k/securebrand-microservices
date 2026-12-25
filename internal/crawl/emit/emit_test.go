package emit

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
)

func TestHashIgnoresSignedURLParams(t *testing.T) {
	e := &Emitter{HMACKey: []byte("k")}
	mk := func(sig string) *fbv1.Comment {
		return &fbv1.Comment{CommentId: 1, PostId: 2, Text: "hi",
			Author:      &fbv1.Author{Id: "9", AvatarUrl: "https://scontent.xx.fbcdn.net/a.jpg?oe=" + sig + "&oh=x" + sig},
			Attachments: []*fbv1.Attachment{{Url: "https://scontent.xx.fbcdn.net/p.jpg?oe=" + sig}}}
	}
	a, b := mk("6A000000"), mk("6B000000")
	e.stamp(Source{}, "comment:1", a, func(o *fbv1.Observation) { a.Obs = o })
	e.stamp(Source{}, "comment:1", b, func(o *fbv1.Observation) { b.Obs = o })
	if !bytes.Equal(a.Obs.ContentHash, b.Obs.ContentHash) || a.Obs.EventId != b.Obs.EventId {
		t.Fatal("re-signed URLs must not change the content hash")
	}
	if a.Author.AvatarUrl == b.Author.AvatarUrl {
		t.Fatal("the published message must keep the real URL")
	}
	c := mk("6A000000")
	c.Text = "edited"
	e.stamp(Source{}, "comment:1", c, func(o *fbv1.Observation) { c.Obs = o })
	if bytes.Equal(a.Obs.ContentHash, c.Obs.ContentHash) {
		t.Fatal("text changes must change the hash")
	}
}

func TestPrivatize(t *testing.T) {
	key := []byte("secret")
	s := gdpr.NewSuppression(nil)
	s.AddReplacement(gdpr.AuthorKey(key, "erased"), "fb:account:erased:x", 0)
	e := &Emitter{HMACKey: key, Suppression: s}

	// D-098: an erased author's comment is kept, text and attachments, under
	// the replacement; nothing that describes the author stays.
	c := &fbv1.Comment{Text: "kept text", Author: &fbv1.Author{Id: "erased", Name: "X", AvatarUrl: "a"},
		Attachments: []*fbv1.Attachment{{Url: "u"}}}
	if !e.Privatize(c) || c.Redacted || c.Text != "kept text" || c.Author.Id != "fb:account:erased:x" || c.Author.Name != "" ||
		c.Author.AvatarUrl != "" || len(c.Author.AuthorKey) == 0 || len(c.Attachments) != 1 {
		t.Fatalf("erased author not replaced: %+v", c)
	}
	e.Pseudonymize = true
	d := &fbv1.Comment{Text: "ok", Author: &fbv1.Author{Id: "someone", Name: "Y", Url: "u"}}
	if !e.Privatize(d) || d.Author.Id != "" || d.Author.Name != "" || len(d.Author.AuthorKey) != 32 || d.Text != "ok" {
		t.Fatalf("pseudonymisation wrong: %+v", d)
	}
}

// Pseudonymisation also clears the people a comment or post tags, which a
// reply carries for the person it answers.
func TestPseudonymizeScrubsMentions(t *testing.T) {
	mention := func() []*fbv1.TextRange {
		return []*fbv1.TextRange{{EntityType: "User", EntityId: "100001", Name: "Some One", Url: "u"}, {EntityType: "Hashtag", Name: "#x"}}
	}
	for _, pseudo := range []bool{false, true} {
		e := &Emitter{HMACKey: []byte("k"), Pseudonymize: pseudo}
		c := &fbv1.Comment{Text: "Some One hi", TextRanges: mention()}
		e.Privatize(c)
		authorless := &fbv1.Comment{TextRanges: mention()}
		e.Privatize(authorless)
		for _, rs := range [][]*fbv1.TextRange{c.TextRanges, authorless.TextRanges} {
			if scrubbed := rs[0].EntityId == "" && rs[0].Name == ""; scrubbed != pseudo || rs[1].Name != "#x" {
				t.Errorf("pseudonymize %v: %+v", pseudo, rs)
			}
		}
	}
}

func TestPostMentionsArePseudonymized(t *testing.T) {
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // nothing is sent; only the message matters
	for _, pseudo := range []bool{false, true} {
		e := &Emitter{HMACKey: []byte("k"), Pseudonymize: pseudo}
		p := &fbv1.Post{PostId: 1, TextRanges: []*fbv1.TextRange{{EntityType: "User", EntityId: "100001", Name: "Some One"}}}
		_ = e.Post(ctx, prod.NewBatch(), Source{}, p)
		if scrubbed := p.TextRanges[0].EntityId == ""; scrubbed != pseudo {
			t.Errorf("pseudonymize %v: %+v", pseudo, p.TextRanges[0])
		}
	}
}

// An erased account's content is kept under its replacement ID (D-098):
// its comment keeps its text, with the author replaced; mentions of it lose
// their name and link; its profile and pictures are dropped. Other
// people's stay.
// An erased person comes back under a new ID (D-127): known at the source by
// the address name, or by the picture with the display name, also where
// people are pseudonymised. A comment that comes with its replacement keeps
// it, whatever the list says of its key.
func TestErasedPersonUnderANewID(t *testing.T) {
	key := []byte("secret")
	const rep = "fb:account:erased:aa"
	const pic = "https://scontent-a.xx.example/v/t39.30808-1/one_n.jpg"
	s := gdpr.NewSuppression(nil)
	s.AddReplacement(gdpr.HandleKey("Ahmad.Demo"), rep, 0)
	s.AddReplacement(gdpr.PictureKey(key, pic+"?a=1", "Ahmad Demo"), rep, 0)
	for name, tc := range map[string]struct {
		a      *fbv1.Author
		page   int64
		erased bool
	}{
		"address name":               {&fbv1.Author{Id: "pfbid0New", Name: "N", Url: "https://m.facebook.com/ahmaddemo?x=1", Type: "User"}, 5, true},
		"picture and name":           {&fbv1.Author{Id: "pfbid0New", Name: "Ahmad  Demo", AvatarUrl: pic + "?b=2"}, 5, true},
		"picture alone":              {&fbv1.Author{Id: "pfbid0New", Name: "Someone Else", AvatarUrl: pic}, 5, false},
		"name alone":                 {&fbv1.Author{Id: "pfbid0New", Name: "Ahmad Demo", AvatarUrl: pic[:len(pic)-9] + "two_n.jpg"}, 5, false},
		"another address name":       {&fbv1.Author{Id: "pfbid0New", Name: "N", Url: "https://www.facebook.com/ahmad.demo.2"}, 5, false},
		"the page the comment is on": {&fbv1.Author{Id: "5", Name: "N", Url: "https://www.facebook.com/ahmad.demo"}, 5, false},
		"stored under a replacement": {&fbv1.Author{Id: "fb:account:erased:bb", AuthorKey: []byte{7}}, 5, false},
	} {
		for _, pseudonymize := range []bool{false, true} {
			c := &fbv1.Comment{PageId: tc.page, Text: "words", Author: proto.Clone(tc.a).(*fbv1.Author)}
			if e := (&Emitter{HMACKey: key, Suppression: s, Pseudonymize: pseudonymize}); !e.Privatize(c) {
				t.Fatalf("%s: not kept", name)
			}
			want := &fbv1.Author{Id: rep, Type: tc.a.Type, AuthorKey: gdpr.AuthorKey(key, rep)}
			switch {
			case gdpr.IsReplacement(tc.a.Id):
				want = tc.a
			case !tc.erased && pseudonymize:
				want = &fbv1.Author{Type: tc.a.Type, AuthorKey: gdpr.AuthorKey(key, tc.a.Id)}
			case !tc.erased:
				want = proto.Clone(tc.a).(*fbv1.Author)
				want.AuthorKey = gdpr.AuthorKey(key, tc.a.Id)
			}
			if !proto.Equal(c.Author, want) {
				t.Errorf("%s (pseudonymised: %v): %v, want %v", name, pseudonymize, c.Author, want)
			}
		}
	}
}

func TestErasedAccountsAreReplaced(t *testing.T) {
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	key := []byte("secret")
	const rep, rep3 = "fb:account:erased:aa", "fb:account:erased:cc"
	s := gdpr.NewSuppression(nil)
	s.AddReplacement(gdpr.AuthorKey(key, "100001"), rep, 0)
	s.AddReplacement(gdpr.AuthorKey(key, "100003"), rep3, 0)
	e := &Emitter{HMACKey: key, Suppression: s}
	mentions := func() []*fbv1.TextRange {
		return []*fbv1.TextRange{{EntityType: "User", EntityId: "100001", Name: "Erased", Url: "https://www.facebook.com/erased"},
			{EntityType: "User", EntityId: "100002", Name: "Kept"}}
	}
	c := &fbv1.Comment{Text: "Erased Kept", TextRanges: mentions(), Author: &fbv1.Author{Id: "100003", Name: "C", Url: "u", AvatarUrl: "a"}}
	if !e.Privatize(c) || c.Redacted || c.Text != "Erased Kept" {
		t.Fatalf("an erased author's comment must be kept: %+v", c)
	}
	if a := c.Author; a.Id != rep3 || a.Name != "" || a.Url != "" || a.AvatarUrl != "" || len(a.AuthorKey) == 0 {
		t.Fatalf("author: %+v", a)
	}
	p := &fbv1.Post{PostId: 1, PageId: 5, TextRanges: mentions(), AuthorId: "100001", AuthorName: "Erased"}
	_ = e.Post(ctx, prod.NewBatch(), Source{}, p)
	if p.AuthorId != rep || p.AuthorName != "" {
		t.Fatalf("post author: %+v", p)
	}
	for _, rs := range [][]*fbv1.TextRange{c.TextRanges, p.TextRanges} {
		if rs[0].EntityId != rep || rs[0].Name != "" || rs[0].Url != "" || rs[1].EntityId != "100002" || rs[1].Name != "Kept" {
			t.Errorf("mentions: %+v", rs)
		}
	}
	s.AddReplacement(gdpr.AccountKey(key, 7), "fb:account:erased:pp", 0)
	if err := e.Page(ctx, prod.NewBatch(), Source{}, &fbv1.Page{PageId: 7, Name: "N"}); err != nil {
		t.Fatal(err)
	}
	pic := &fbv1.Media{MediaId: "p", PageId: 7, OwnerType: "page", OwnerId: 7, Kind: fbv1.MediaKind_MEDIA_KIND_PROFILE_PIC}
	photo := &fbv1.Media{MediaId: "f", PageId: 7, PostId: 3, OwnerType: "post", OwnerId: 3, Kind: fbv1.MediaKind_MEDIA_KIND_PHOTO}
	_ = e.Media(ctx, prod.NewBatch(), Source{}, pic)
	_ = e.Media(ctx, prod.NewBatch(), Source{}, photo)
	if pic.Obs != nil || photo.Obs == nil || photo.PageId != 7 {
		t.Fatalf("an erased account's picture must be dropped and its post's photo kept (page id untouched by crawlers): %v %v %d",
			pic.Obs, photo.Obs, photo.PageId)
	}
	if !e.PageErased(7) || e.PageErased(8) {
		t.Fatal("an erased account's page must no longer be crawled, and only its")
	}
}

// What a task already running when its page was erased finds is not
// published: comments, posts and media are dropped (a comment privatized on
// its own is redacted).
func TestErasedPageIsNotPublished(t *testing.T) {
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // nothing is sent; only what reaches the batch matters
	s := gdpr.NewSuppression(nil)
	s.Add(nil, 9)
	e := &Emitter{HMACKey: []byte("k"), Suppression: s}
	c := &fbv1.Comment{CommentId: 1, PageId: 9, Text: "hi", Author: &fbv1.Author{Id: "100001", Name: "A"},
		TextRanges: []*fbv1.TextRange{{EntityType: "User", EntityId: "100002", Name: "B"}}}
	if e.Privatize(c) || !c.Redacted || c.Text != "" || c.Author.Id != "" || c.TextRanges != nil {
		t.Fatalf("comment of an erased page: %+v", c)
	}
	published := &fbv1.Comment{CommentId: 4, PageId: 9, Text: "hi"}
	if keep, err := e.Comment(ctx, prod.NewBatch(), Source{}, published); keep || err != nil || published.Obs != nil {
		t.Fatalf("comment of an erased page was stamped for publishing: %v", err)
	}
	p := &fbv1.Post{PostId: 2, PageId: 9}
	if err := e.Post(ctx, prod.NewBatch(), Source{}, p); err != nil || p.Obs != nil {
		t.Fatalf("post of an erased page was stamped for publishing: %v", err)
	}
	m := &fbv1.Media{MediaId: "m", PageId: 9}
	if err := e.Media(ctx, prod.NewBatch(), Source{}, m); err != nil || m.Obs != nil {
		t.Fatalf("media of an erased page was stamped for publishing: %v", err)
	}
	other := &fbv1.Comment{CommentId: 3, PageId: 8, Text: "kept", Author: &fbv1.Author{Id: "100003"}}
	if !e.Privatize(other) || other.Text != "kept" {
		t.Fatal("another page's comment was redacted")
	}
}

// post runs a post through the emitter (nothing is sent).
func post(t *testing.T, e *Emitter, p *fbv1.Post) {
	t.Helper()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: []string{"127.0.0.1:1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = e.Post(ctx, prod.NewBatch(), Source{}, p)
}

// A shared post's owner is a mention like any other: a person is cleared
// when pseudonymising, and replaced when erased (D-098); a Page stays.
func TestSharedOwnerScrubbed(t *testing.T) {
	key := []byte("secret")
	erased := gdpr.NewSuppression(nil)
	erased.Add(gdpr.AuthorKey(key, "100009"), 0)
	replaced := gdpr.NewSuppression(nil)
	replaced.AddReplacement(gdpr.AuthorKey(key, "100009"), "fb:account:erased:9", 0)
	cases := []struct {
		name    string
		e       *Emitter
		id, typ string
		cleared bool
	}{
		{"person kept", &Emitter{HMACKey: key}, "100001", "User", false},
		{"person pseudonymized", &Emitter{HMACKey: key, Pseudonymize: true}, "100001", "User", true},
		{"page kept when pseudonymized", &Emitter{HMACKey: key, Pseudonymize: true}, "100002", "Page", false},
		{"erased person without a replacement", &Emitter{HMACKey: key, Suppression: erased}, "100009", "User", true},
		{"other person beside an erasure", &Emitter{HMACKey: key, Suppression: erased}, "100001", "User", false},
	}
	for _, c := range cases {
		p := &fbv1.Post{SharedOwnerId: c.id, SharedOwnerUrl: "https://www.facebook.com/x", SharedOwnerType: c.typ}
		post(t, c.e, p)
		if cleared := p.SharedOwnerId == "" && p.SharedOwnerUrl == ""; cleared != c.cleared {
			t.Errorf("%s: %+v", c.name, p)
		}
	}
	p := &fbv1.Post{SharedOwnerId: "100009", SharedOwnerUrl: "https://www.facebook.com/x", SharedOwnerType: "User"}
	post(t, &Emitter{HMACKey: key, Suppression: replaced}, p)
	if p.SharedOwnerId != "fb:account:erased:9" || p.SharedOwnerUrl != "" {
		t.Errorf("erased person: %+v", p)
	}
}

// Co-authors are named in full (the owner, 20 Dec); an erased person among
// them is replaced (D-098; dropped without a replacement), people are
// dropped when pseudonymising. Pages stay.
func TestCoauthorsScrubbed(t *testing.T) {
	key := []byte("secret")
	erased := gdpr.NewSuppression(nil)
	erased.Add(gdpr.AuthorKey(key, "100009"), 0)
	replaced := gdpr.NewSuppression(nil)
	replaced.AddReplacement(gdpr.AuthorKey(key, "100009"), "fb:account:erased:9", 0)
	coauthors := func() []*fbv1.Actor {
		return []*fbv1.Actor{{Id: "100002", Name: "Co Page", Type: "Page"}, {Id: "100009", Name: "Erased", Type: "User"},
			{Id: "100001", Name: "Kept", Type: "User"}}
	}
	ids := func(as []*fbv1.Actor) (out []string) {
		for _, a := range as {
			out = append(out, a.Id)
		}
		return out
	}
	for _, c := range []struct {
		name string
		e    *Emitter
		want []string
	}{
		{"full", &Emitter{HMACKey: key}, []string{"100002", "100009", "100001"}},
		{"erased person without a replacement", &Emitter{HMACKey: key, Suppression: erased}, []string{"100002", "100001"}},
		{"erased person", &Emitter{HMACKey: key, Suppression: replaced}, []string{"100002", "fb:account:erased:9", "100001"}},
		{"pseudonymized", &Emitter{HMACKey: key, Pseudonymize: true}, []string{"100002"}},
	} {
		p := &fbv1.Post{Coauthors: coauthors()}
		post(t, c.e, p)
		if got := ids(p.Coauthors); strings.Join(got, ",") != strings.Join(c.want, ",") {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// Read again after the erasure, a share of an erased account's post doesn't
// bring back its link: not when the owner's id says whose it is, nor when
// only the link does (by handle or number). An erased page counts like an
// erased person, as the owner, a co-author or a mention.
func TestErasedAccountsStayOutOfSharesAndTags(t *testing.T) {
	key := []byte("secret")
	const rep, page = "fb:account:erased:aa", "100064000000777"
	s := gdpr.NewSuppression(nil)
	s.AddReplacement(gdpr.AuthorKey(key, page), rep, 0)
	s.AddReplacement(gdpr.RefKey(key, "v:the.page"), rep, 0)
	for name, c := range map[string]struct {
		owner, ownerType, link string
		erased, unlinked       bool
	}{
		"owner is the erased page":     {page, "Page", "https://www.facebook.com/reel/41", true, true},
		"link by handle":               {"", "", "https://www.facebook.com/The.Page/posts/pfbid0a", false, true},
		"link by number":               {"", "", "https://www.facebook.com/permalink.php?story_fbid=1&id=" + page, false, true},
		"number inside a photo link":   {"", "", "https://www.facebook.com/photo.php?fbid=9&set=pb." + page + ".-2207520000", false, true},
		"a guest's post on the page":   {"100000000000555", "User", "https://www.facebook.com/the.page/posts/9", false, true},
		"another page":                 {"100064000000888", "Page", "https://www.facebook.com/other.page/posts/1", false, false},
		"a longer number and handle":   {"", "", "https://www.facebook.com/the.page.fans/posts/" + page + "1", false, false},
		"a link that names no account": {"", "", "https://www.facebook.com/reel/41", false, false},
	} {
		for _, pseudonymize := range []bool{false, true} {
			p := &fbv1.Post{SharedPostId: proto.Int64(41), SharedPostUrl: c.link, SharedOwnerId: c.owner, SharedOwnerType: c.ownerType,
				FacebookLinks: []string{c.link, "https://www.facebook.com/someone.else"}}
			if c.owner != "" {
				p.SharedOwnerUrl = "https://www.facebook.com/owner"
			}
			post(t, &Emitter{HMACKey: key, Suppression: s, Pseudonymize: pseudonymize}, p)
			if (p.SharedPostUrl == "") != c.unlinked || p.GetSharedPostId() != 41 {
				t.Errorf("%s (pseudonymize %v): link %q, post %d", name, pseudonymize, p.SharedPostUrl, p.GetSharedPostId())
			}
			if c.erased && (p.SharedOwnerId != rep || p.SharedOwnerUrl != "") || !c.erased && p.SharedOwnerId == rep {
				t.Errorf("%s (pseudonymize %v): owner %q %q", name, pseudonymize, p.SharedOwnerId, p.SharedOwnerUrl)
			}
			if n := len(p.FacebookLinks); p.FacebookLinks[n-1] != "https://www.facebook.com/someone.else" || slices.Contains(p.FacebookLinks, c.link) == c.unlinked {
				t.Errorf("%s (pseudonymize %v): links %v", name, pseudonymize, p.FacebookLinks)
			}
		}
	}

	p := &fbv1.Post{Coauthors: []*fbv1.Actor{{Id: page, Name: "The Page", Type: "Page"}},
		TextRanges: []*fbv1.TextRange{{EntityType: "Page", EntityId: page, Name: "The Page", Url: "https://www.facebook.com/the.page"}}}
	post(t, &Emitter{HMACKey: key, Suppression: s}, p)
	if a := p.Coauthors[0]; a.Id != rep || a.Name != "" || a.Type != "Page" {
		t.Errorf("co-author: %+v", a)
	}
	if r := p.TextRanges[0]; r.EntityId != rep || r.Name != "" || r.Url != "" || r.EntityType != "Page" {
		t.Errorf("tag: %+v", r)
	}
}
