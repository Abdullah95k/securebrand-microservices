package parse

import (
	"strings"
	"testing"

	"github.com/tidwall/gjson"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
)

// Facebook's answers name a post's photo or video by its id alone first
// (attachments[].media) and give its addresses only in the next copy
// (attachments[].styles.attachment.media), then repeat both in the story's
// nested copy. Each is one media of the post, with its addresses, whatever
// the order; until 2 January 2027 the bare first copy hid the others, and 99
// of 100 single photos, videos and reels were stored without a file.
func TestTimelineMediaNamedByIDFirst(t *testing.T) {
	bare := func(tn string) string { return `{"media":{"__typename":"` + tn + `","id":"900"}}` }
	full := func(tn, fields string) string {
		return `{"styles":{"attachment":{"media":{"__typename":"` + tn + `","id":"900",` + fields + `}}}}`
	}
	photo := full("Photo", `"photo_image":{"uri":"https://scontent.example/900.jpg","width":1080,"height":1350}`)
	video := full("Video", `"playable_duration_in_ms":31000,"preferred_thumbnail":{"image":{"uri":"https://scontent.example/900t.jpg"}},
		"videoDeliveryLegacyFields":{"browser_native_sd_url":"https://video.example/900sd.mp4","browser_native_hd_url":"https://video.example/900hd.mp4"},
		"video_available_captions_locales":[{"locale":"ar_AR","captions_url":"https://scontent.example/900.srt"}]`)
	for name, c := range map[string]struct {
		atts, url, variants string
		typ                 fbv1.PostType
		captions            int
	}{
		"photo":            {bare("Photo") + "," + photo, "https://www.facebook.com/p/22", "original", fbv1.PostType_POST_TYPE_PHOTO, 0},
		"photo, the other": {photo + "," + bare("Photo"), "https://www.facebook.com/p/22", "original", fbv1.PostType_POST_TYPE_PHOTO, 0},
		"video":            {bare("Video") + "," + video, "https://www.facebook.com/p/22", "sd,hd,thumbnail", fbv1.PostType_POST_TYPE_VIDEO, 1},
		"reel":             {bare("Video") + "," + video, "https://www.facebook.com/reel/900/", "sd,hd,thumbnail", fbv1.PostType_POST_TYPE_REEL, 1},
		"only the id":      {bare("Photo") + "," + bare("Photo"), "https://www.facebook.com/p/22", "", fbv1.PostType_POST_TYPE_PHOTO, 0},
	} {
		for _, place := range []string{"the story", "its nested copy", "both"} {
			t.Run(name+" in "+place, func(t *testing.T) {
				own, nested := `"attachments":[`+c.atts+`]`, `"comet_sections":{"content":{"story":{"__typename":"Story","id":"S:22","attachments":[`+c.atts+`]}}}`
				body := map[string]string{"the story": own, "its nested copy": `"attachments":[` + bare(map[bool]string{true: "Photo", false: "Video"}[strings.HasPrefix(name, "photo") || name == "only the id"]) + `],` + nested, "both": own + "," + nested}[place]
				st := `{"__typename":"Story","id":"S:22","post_id":"22","url":"` + c.url + `","creation_time":1700000100,` + body + `}`
				res, rep := Timeline([]gjson.Result{gjson.Parse(`{"data":{"node":{"__typename":"Page","timeline_list_feed_units":{"edges":[` + wrapEdges(st) +
					`],"page_info":{"has_next_page":false,"end_cursor":""}}}}}`)}, 5, "https://www.facebook.com")
				if !rep.OK() || len(res.Posts) != 1 {
					t.Fatalf("missing %v, %d posts", rep.Missing, len(res.Posts))
				}
				b := res.Posts[0]
				var got []string
				for _, m := range b.Media {
					got = append(got, m.Variant)
				}
				if strings.Join(got, ",") != c.variants {
					t.Errorf("files %v, want %s", got, c.variants)
				}
				want := 0
				if c.variants != "" {
					want = 1
				}
				if len(b.Post.MediaIds) != want {
					t.Errorf("the post names %d media, want %d", len(b.Post.MediaIds), want)
				}
				if b.Post.Type != c.typ {
					t.Errorf("type %v, want %v", b.Post.Type, c.typ)
				}
				if len(b.Captions) != c.captions {
					t.Errorf("%d caption tracks, want %d", len(b.Captions), c.captions)
				}
			})
		}
	}
}

// What only a later copy of the same object holds is found too, and nothing
// twice: the files of a post's second nested copy, a comment that an earlier
// object only points at, its picture, and a page's own lines, but not those of
// another page shown inside it.
func TestLaterCopies(t *testing.T) {
	post := `{"__typename":"Story","id":"S:22","post_id":"22","url":"https://www.facebook.com/p/22","creation_time":1700000100,"comet_sections":{
		"a_header":{"story":{"__typename":"Story","id":"S:22","feedback":{"__typename":"Feedback","id":"fb22"}}},
		"content":{"story":{"__typename":"Story","id":"S:22","feedback":{"__typename":"Feedback","id":"fb22","share_count":{"count":7}},
			"attachments":[{"media":{"__typename":"Photo","id":"901","image":{"uri":"https://scontent.example/901s.jpg","width":100,"height":100}},
				"styles":{"attachment":{"media":{"__typename":"Photo","id":"901","accessibility_caption":"a bridge","viewer_image":{"uri":"https://scontent.example/901.jpg","width":1080,"height":720}},
				"extra":{"__typename":"GenericAttachmentMedia","image":{"uri":"https://scontent.example/card.jpg","width":50,"height":50}}}}}]}},
		"footer":{"story":{"__typename":"Story","id":"S:22","card":{"__typename":"GenericAttachmentMedia","image":{"uri":"https://scontent.example/card.jpg","width":50,"height":50}}}}}}`
	res, rep := Timeline([]gjson.Result{gjson.Parse(`{"data":{"node":{"__typename":"Page","timeline_list_feed_units":{"edges":[{"node":{"__typename":"Story","id":"S:22"}},` +
		wrapEdges(post) + `],"page_info":{"has_next_page":false,"end_cursor":""}}}}}`)}, 5, "https://www.facebook.com")
	if !rep.OK() || len(res.Posts) != 1 {
		t.Fatalf("missing %v, %d posts", rep.Missing, len(res.Posts))
	}
	b := res.Posts[0]
	if len(b.Media) != 2 || b.Media[0].SourceUrl != "https://scontent.example/901.jpg" || b.Media[0].AltText != "a bridge" || b.Media[1].Variant != "link_preview" {
		t.Errorf("the post's files: %v", b.Media)
	}
	if b.Post.ShareCount == nil || *b.Post.ShareCount != 7 {
		t.Errorf("shares %v, want 7", b.Post.ShareCount)
	}

	cs, _ := Comments([]gjson.Result{gjson.Parse(`{"data":{"node":{"id":"fb22","comments":{"edges":[{"focused":{"__typename":"Comment","id":"c1"},
		"node":{"__typename":"Comment","id":"c1","legacy_fbid":"71","created_time":1700000200,"body":{"text":"nice"},"author":{"id":"8","name":"B"},"feedback":{"id":"cf"},
		"attachments":[{"media":{"__typename":"Photo","id":"902"},"style_type_renderer":{"attachment":{"media":{"__typename":"Photo","id":"902","image":{"uri":"https://scontent.example/902.jpg"}}}}}]}}],
		"page_info":{"has_next_page":false}}}}}`)}, CommentContext{PostID: 22, PageID: 5})
	if len(cs.Comments) != 1 || cs.Comments[0].Comment.Text != "nice" || len(cs.Comments[0].Media) != 1 || len(cs.Comments[0].Comment.Attachments) != 1 {
		t.Errorf("the comment: %+v", cs.Comments)
	}

	blob := func(s string) string { return `<script type="application/json" data-sjs>` + s + `</script>` }
	p, _ := Page([]byte(blob(`{"user":{"__typename":"User","id":"5","name":"Shop"}}`)+
		blob(`{"user":{"__typename":"User","id":"5","suggested":{"__typename":"User","id":"6","line":{"text":"9M followers"}}}}`)+
		blob(`{"user":{"__typename":"User","id":"5","header":{"line":{"text":"12K followers"}},"category_name":"Shopping"}}`)), 5, 5)
	if p == nil || p.Name != "Shop" || p.FollowersCount == nil || *p.FollowersCount != 12000 || len(p.Categories) != 1 {
		t.Errorf("the page: %v", p)
	}
}

// The addresses of Facebook's newer player are read where the older fields are
// missing.
func TestVideoDeliveryResponse(t *testing.T) {
	it := &mediaItem{typename: "Video", copies: []gjson.Result{gjson.Parse(`{"id":"900"}`), gjson.Parse(`{"id":"900","videoDeliveryResponseFragment":{"videoDeliveryResponseResult":{
		"progressive_urls":[{"progressive_url":"https://video.example/hd.mp4","metadata":{"quality":"HD"}},{"progressive_url":"https://video.example/sd.mp4","metadata":{"quality":"SD"}}]}}}`)}}
	got := map[string]string{}
	for _, m := range it.files(Owner{Type: "post", ID: 22, PostID: 22, PageID: 5}) {
		got[m.Variant] = m.SourceUrl
	}
	if len(got) != 2 || got["sd"] != "https://video.example/sd.mp4" || got["hd"] != "https://video.example/hd.mp4" {
		t.Errorf("files %v", got)
	}
}
