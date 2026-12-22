package mentions

import (
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
)

func TestNormalizeRef(t *testing.T) {
	for in, want := range map[string]string{
		"Some.Page": "v:some.page", "v:Some.Page": "v:some.page", "id:42424242": "id:42424242", "42424242": "id:42424242",
		"https://www.facebook.com/profile.php?id=7": "id:7", "id:007": "", "v:ab": "", "": "", "bad name!": "", "groups": "",
	} {
		if got := NormalizeRef(in); got != want {
			t.Errorf("NormalizeRef(%q) = %q, want %q", in, got, want)
		}
	}
}

func refs(ts []Target) map[string]string {
	out := map[string]string{}
	for _, x := range ts {
		out[x.Ref] = x.Via + "/" + x.Kind
	}
	return out
}

// A post mentions its tags (people and pages, not hashtags), facebook.com
// links in its text, ranges and attachments, and the owner of what it
// shares; never its own page.
func TestFromPost(t *testing.T) {
	p := &fbv1.Post{PostId: 1, PageId: 500, AuthorId: "500", Text: "Hi facebook.com/linked.page and facebook.com/500",
		TextRanges: []*fbv1.TextRange{
			{EntityType: "User", EntityId: "100000000000101", Url: "https://www.facebook.com/a.person"},
			{EntityType: "Page", Url: "https://www.facebook.com/tagged.page"},
			{EntityType: "Hashtag", EntityId: "h1", Url: "https://www.facebook.com/hashtag/x"},
			{EntityType: "Group", EntityId: "77", Url: "https://www.facebook.com/groups/77"},
			{EntityType: "ExternalUrl", Url: "https://l.facebook.com/l.php?u=https%3A%2F%2Fwww.facebook.com%2Franged.page"},
			{EntityType: "Page", EntityId: "500"}, // itself
		},
		FacebookLinks: []string{"https://m.facebook.com/profile.php?id=100000000000303", "https://www.facebook.com/linked.page"},
		SharedOwnerId: "100064000000404", SharedOwnerType: "Page", SharedPostUrl: "https://www.facebook.com/x/posts/1",
		Coauthors: []*fbv1.Actor{{Id: "100064000000505", Type: "Page", Url: "https://www.facebook.com/copage"},
			{Id: "100000000000606", Type: "User"}, {Id: "500", Type: "Page"}},
	}
	want := map[string]string{
		// A User may be a person or a new-style page: unknown.
		"id:100000000000101": "tag/unknown", "v:tagged.page": "tag/page", "v:ranged.page": "link/unknown",
		"v:linked.page": "link/unknown", "id:100000000000303": "link/unknown", "id:100064000000404": "share/page",
		"id:100064000000505": "coauthor/page", "id:100000000000606": "coauthor/unknown",
	}
	if got := refs(FromPost(p)); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
	// Without a named owner, the shared post's link names it.
	if got := refs(FromPost(&fbv1.Post{PageId: 500, SharedPostUrl: "https://www.facebook.com/origin.page/posts/9"})); got["v:origin.page"] != "share/unknown" {
		t.Fatalf("shared post link: %v", got)
	}
}

// A comment's author counts only with the switch on; a redacted comment
// (an erased author) and a page answering on its own post mention nothing.
func TestFromComment(t *testing.T) {
	c := &fbv1.Comment{CommentId: 9, PostId: 1, PageId: 500, Text: "see facebook.com/linked.page",
		Author:     &fbv1.Author{Id: "100000000000555", Type: "User", Url: "https://www.facebook.com/the.author"},
		TextRanges: []*fbv1.TextRange{{EntityType: "User", EntityId: "100000000000101"}},
		CreatedAt:  timestamppb.New(time.Unix(1_700_000_000, 0))}
	if got := refs(FromComment(c, Options{})); len(got) != 2 || got["id:100000000000555"] != "" {
		t.Fatalf("without authors: %v", got)
	}
	got := refs(FromComment(c, Options{CommentAuthors: true}))
	if got["id:100000000000555"] != "author/unknown" || len(got) != 3 {
		t.Fatalf("with authors: %v", got)
	}
	evs := CommentEvents(c, Options{CommentAuthors: true})
	if len(evs) != 3 || evs[0].CommentID != 9 || evs[0].PageID != 500 || !evs[0].At.Equal(time.Unix(1_700_000_000, 0)) {
		t.Fatalf("events %+v", evs)
	}
	page := &fbv1.Comment{PageId: 500, Author: &fbv1.Author{Id: "500", Type: "Page"}}
	if got := FromComment(page, Options{CommentAuthors: true}); len(got) != 0 {
		t.Fatalf("the page's own answer: %v", got)
	}
	red := &fbv1.Comment{PageId: 500, Redacted: true, Author: &fbv1.Author{AuthorKey: []byte{1}}}
	if got := FromComment(red, Options{CommentAuthors: true}); got != nil {
		t.Fatalf("redacted: %v", got)
	}
	// Pseudonymized: the author has no id or link, so is no mention.
	pseudo := &fbv1.Comment{PageId: 500, Author: &fbv1.Author{AuthorKey: []byte{1}, Type: "User"}}
	if got := FromComment(pseudo, Options{CommentAuthors: true}); len(got) != 0 {
		t.Fatalf("pseudonymized: %v", got)
	}
}
