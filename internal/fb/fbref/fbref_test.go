package fbref

import (
	"reflect"
	"testing"
)

func TestURL(t *testing.T) {
	for in, want := range map[string]string{
		"https://www.facebook.com/SomePage":                                             "v:somepage",
		"facebook.com/some.page/":                                                       "v:some.page",
		"http://m.facebook.com/some.page?ref=bookmarks":                                 "v:some.page",
		"https://web.facebook.com/some.page/posts/pfbid0abc":                            "v:some.page",
		"https://www.facebook.com/some.page/photos/a.1/2/":                              "v:some.page",
		"https://www.facebook.com/profile.php?id=100000000000101":                       "id:100000000000101",
		"https://www.facebook.com/profile.php?id=0123":                                  "",
		"https://www.facebook.com/people/Some-One/100000000000202/":                     "id:100000000000202",
		"https://www.facebook.com/pages/Some-Page/123456789":                            "id:123456789",
		"https://www.facebook.com/p/Some-Page-100064000000303/":                         "id:100064000000303",
		"https://www.facebook.com/100064000000404":                                      "id:100064000000404",
		"https://fb.com/some.page":                                                      "v:some.page",
		"https://l.facebook.com/l.php?u=https%3A%2F%2Fwww.facebook.com%2Fshim.page&h=x": "v:shim.page",
		"https://l.facebook.com/l.php?u=https%3A%2F%2Fexample.org%2F":                   "",
		"https://www.facebook.com/groups/123456/":                                       "",
		"https://www.facebook.com/events/123456/":                                       "",
		"https://www.facebook.com/hashtag/erbil":                                        "",
		"https://www.facebook.com/watch/?v=1":                                           "",
		"https://www.facebook.com/share/p/abc/":                                         "",
		"https://www.facebook.com/photo.php?fbid=1":                                     "",
		"https://www.facebook.com/story.php?story_fbid=1&id=2":                          "id:2",
		"https://www.facebook.com/permalink.php?story_fbid=1&id=100064000000505":        "id:100064000000505",
		"https://www.facebook.com/reel/123":                                             "",
		"https://www.facebook.com/":                                                     "",
		"https://www.facebook.com/abc":                                                  "", // shorter than any username
		"https://scontent.xx.fbcdn.net/v/t1/x.jpg":                                      "",
		"https://notfacebook.com/some.page":                                             "",
		"https://example.org/facebook.com/some.page":                                    "",
	} {
		if got := URL(in); got != want {
			t.Errorf("URL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestInText(t *testing.T) {
	text := "Follow facebook.com/some.page, and https://www.facebook.com/profile.php?id=100000000000101. " +
		"Also www.facebook.com/some.page again and fb.com/other.page! Not facebook.com/groups/1 nor notfacebook.com/x.page"
	want := []string{"v:some.page", "id:100000000000101", "v:other.page"}
	if got := InText(text); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// Written right before Arabic or Kurdish text, or in brackets.
	if got := InText("facebook.com/some.pageسڵاو (facebook.com/other.page) «facebook.com/third.page»"); !reflect.DeepEqual(got,
		[]string{"v:some.page", "v:other.page", "v:third.page"}) {
		t.Fatalf("links before other text: %v", got)
	}
	if InText("no links here") != nil {
		t.Fatal("refs in plain text")
	}
}

func TestInLink(t *testing.T) {
	for in, want := range map[string][]string{
		"https://www.facebook.com/Some.Page/posts/12":                                     {"v:some.page", "id:12"},
		"https://www.facebook.com/permalink.php?story_fbid=12&id=100064000000505":         {"id:100064000000505", "id:12"},
		"https://www.facebook.com/photo.php?fbid=12&set=pb.100064000000505.-2207520000":   {"id:12", "id:100064000000505", "id:2207520000"},
		"https://l.facebook.com/l.php?u=https%3A%2F%2Fwww.facebook.com%2F100064000000505": {"id:100064000000505", "id:3", "id:2"},
		"https://www.facebook.com/groups/some.group/":                                     nil,
		"": nil,
	} {
		if got := InLink(in); !reflect.DeepEqual(got, want) {
			t.Errorf("InLink(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestHandle(t *testing.T) {
	for in, want := range map[string]string{
		"https://www.facebook.com/Some.Page":                   "Some.Page",
		"https://m.facebook.com/some.page/":                    "some.page",
		"https://www.facebook.com/profile.php?id=100000000001": "",
		"https://www.facebook.com/people/Name/100000000001":    "",
		"https://www.facebook.com/groups/123":                  "",
		"https://www.facebook.com/some.page/posts/1":           "",
		"https://example.com/some.page":                        "",
		"":                                                     "",
	} {
		if got := Handle(in); got != want {
			t.Errorf("Handle(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAddressNameAndPicture(t *testing.T) {
	for in, want := range map[string]string{
		"https://www.facebook.com/Ahmad.Demo.7":                    "Ahmad.Demo.7",
		"https://m.facebook.com/ahmaddemo7/?__tn__=x":              "ahmaddemo7",
		"https://www.facebook.com/100000000001":                    "",
		"https://www.facebook.com/pfbid0AbcDef":                    "",
		"https://www.facebook.com/people/Ahmad-Demo/pfbid0AbcDef/": "",
		"https://www.facebook.com/profile.php?id=100000000001":     "",
		"https://www.facebook.com/...":                             "",
		"https://www.facebook.com/ahmad.demo/posts/1":              "",
	} {
		if got := AddressName(in); got != want {
			t.Errorf("AddressName(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"https://scontent-a.xx.example/v/t39.30808-1/1_2_3_n.jpg?stp=c0&oh=x": "1_2_3_n.jpg",
		"https://scontent-b.yy.example/v/t39.30808-1/1_2_3_n.jpg?oe=y":        "1_2_3_n.jpg",
		"https://scontent-a.xx.example/v/t1.30497-1/8_9_n.jpg?stp=c0":         "",
		"https://static.xx.example/rsrc.php/v3/yo/r/x.gif":                    "",
		"https://www.facebook.com/images/rsrc.php/v3/x.gif":                   "",
		"https://scontent-a.xx.example/":                                      "",
		"":                                                                    "",
	} {
		if got := Picture(in); got != want {
			t.Errorf("Picture(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCodes(t *testing.T) {
	for in, want := range map[string]string{"pfbid0AbcDef": "id:pfbid0AbcDef", "pfbid0abcdef": "id:pfbid0abcdef",
		"pfbid": "", "xpfbid0AbcDef": "", "pfbid0Abc-Def": "", "100000000001": "", "": ""} {
		if got := Code(in); got != want {
			t.Errorf("Code(%q) = %q, want %q", in, got, want)
		}
	}
	got := CodesIn("https://www.facebook.com/people/A/pfbid0AbcDef/?x=pfbid0AbcDef&y=pfbid1Zzzz")
	if want := []string{"id:pfbid0AbcDef", "id:pfbid1Zzzz"}; !reflect.DeepEqual(got, want) {
		t.Errorf("CodesIn = %q, want %q", got, want)
	}
}
