package parse

import (
	"testing"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
)

// A page's pictures keep their media IDs while the picture is the same,
// however its signed link changes, and get new ones when it changes.
func TestPageImagesFollowThePicture(t *testing.T) {
	page := func(pic, cover string) *fbv1.Page {
		return &fbv1.Page{PageId: 7, ProfilePicture: &fbv1.ImageRef{Url: pic}, CoverPhoto: &fbv1.ImageRef{Url: cover}}
	}
	a := PageImages(page("https://scontent.example/v/t39/111_222_n.jpg?oe=AAAA&oh=x", "https://scontent.example/v/t39/333_444_n.jpg?oe=AAAA"))
	b := PageImages(page("https://scontent.example/v/t39/111_222_n.jpg?oe=BBBB&oh=y", "https://scontent.example/v/t39/333_444_n.jpg?oe=CCCC"))
	c := PageImages(page("https://scontent.example/v/t39/555_666_n.jpg?oe=BBBB", "https://scontent.example/v/t39/333_444_n.jpg?oe=CCCC"))
	if len(a) != 2 || a[0].Kind != fbv1.MediaKind_MEDIA_KIND_PROFILE_PIC || a[1].Kind != fbv1.MediaKind_MEDIA_KIND_COVER ||
		a[0].OwnerType != "page" || a[0].OwnerId != 7 || a[0].PageId != 7 {
		t.Fatalf("%+v", a)
	}
	if a[0].MediaId != b[0].MediaId || a[1].MediaId != b[1].MediaId {
		t.Fatal("the same picture under a new signed link got a new media ID")
	}
	if c[0].MediaId == a[0].MediaId || c[1].MediaId != a[1].MediaId {
		t.Fatal("a changed profile picture kept its media ID, or an unchanged cover lost it")
	}
	if got := PageImages(&fbv1.Page{PageId: 7}); len(got) != 0 {
		t.Fatalf("a page without pictures: %+v", got)
	}
}

// A commenter's picture (D-097) belongs to their account, keeps its media
// ID while the picture is the same and is left out without a numeric id or
// a link.
func TestAuthorPictureFollowsThePicture(t *testing.T) {
	a := AuthorPicture(&fbv1.Author{Id: "42", AvatarUrl: "https://scontent.example/v/t39/777_888_n.jpg?stp=c0&oe=AAAA", AuthorKey: []byte("k")})
	b := AuthorPicture(&fbv1.Author{Id: "42", AvatarUrl: "https://scontent.example/v/t39/777_888_n.jpg?stp=c0&oe=BBBB"})
	c := AuthorPicture(&fbv1.Author{Id: "42", AvatarUrl: "https://scontent.example/v/t39/999_000_n.jpg?oe=BBBB"})
	if a == nil || a.Kind != fbv1.MediaKind_MEDIA_KIND_PROFILE_PIC || a.OwnerType != OwnerAccount || a.OwnerId != 42 ||
		a.PageId != 42 || string(a.AuthorKey) != "k" || a.SourceUrl == "" {
		t.Fatalf("%+v", a)
	}
	if b == nil || a.MediaId != b.MediaId {
		t.Fatal("the same picture under a new signed link got a new media ID")
	}
	if c == nil || c.MediaId == a.MediaId {
		t.Fatal("a changed picture kept its media ID")
	}
	for _, au := range []*fbv1.Author{nil, {Id: "42"}, {Id: "pfbid0abc", AvatarUrl: "https://scontent.example/x.jpg"}, {Id: "0", AvatarUrl: "https://scontent.example/x.jpg"}} {
		if got := AuthorPicture(au); got != nil {
			t.Fatalf("%+v: %+v", au, got)
		}
	}
}
