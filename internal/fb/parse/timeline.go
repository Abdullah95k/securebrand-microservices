package parse

import (
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
)

// Version of the timeline parser, recorded in Observation.parser_version.
const TimelineVersion = 1

// PostBundle is one parsed post and its media.
type PostBundle struct {
	Post  *fbv1.Post
	Media []*fbv1.Media
	// Captions are the caption files the post's videos link to (D-056).
	Captions []CaptionRef
}

// FileKind is the post's type when it is one of those that have a photo or
// video, or "".
func (b PostBundle) FileKind() string {
	switch b.Post.GetType() {
	case fbv1.PostType_POST_TYPE_PHOTO:
		return "photo"
	case fbv1.PostType_POST_TYPE_ALBUM:
		return "album"
	case fbv1.PostType_POST_TYPE_VIDEO:
		return "video"
	case fbv1.PostType_POST_TYPE_REEL:
		return "reel"
	}
	return ""
}

// HasFile reports whether the answer gave the address of a photo or video of
// the post: a video's thumbnail alone is none.
func (b PostBundle) HasFile() bool {
	return slices.ContainsFunc(b.Media, func(m *fbv1.Media) bool {
		return m.Variant == "original" || m.Variant == "sd" || m.Variant == "hd"
	})
}

// TimelineResult is one parsed timeline page.
type TimelineResult struct {
	Posts    []PostBundle
	PageInfo PageInfo
	NodeNull bool
	// NoFeed: the node has no feed at all, which is not an empty timeline.
	// The id named something without a timeline (a new-style page's older
	// Page object), or Facebook shows no feed of it. It concerns this page
	// only: the query and the parser are fine.
	NoFeed bool
}

var timelineConnections = []string{"timeline_list_feed_units", "timeline_feed_units", "posts"}

// Timeline parses a timeline pagination response.
func Timeline(parts []gjson.Result, pageID int64, baseURL string) (TimelineResult, Report) {
	var rep Report
	res := TimelineResult{PageInfo: FindPageInfo(parts, timelineConnections, "Story")}
	nodes := Collect(parts, append([]string{"Story", "Comment", "Feedback"}, mediaTypenames...)...)
	for _, n := range nodes {
		if n.Typename != "Story" || n.Ancestor("Story") != nil {
			continue
		}
		b, r := story(n, nodes, pageID, baseURL)
		for i := 0; b.Post == nil && i < len(n.Copies); i++ { // the first copy may only name it
			n.V, n.Copies[i] = n.Copies[i], n.V
			b, r = story(n, nodes, pageID, baseURL)
		}
		rep.Merge(r)
		if b.Post != nil {
			res.Posts = append(res.Posts, b)
		}
	}
	if len(res.Posts) == 0 && allNodesNull(parts) {
		res.NodeNull = true
	}
	if len(parts) > 0 && len(res.Posts) == 0 && !res.NodeNull && !hasFeed(parts) {
		res.NoFeed = true
	}
	if !res.PageInfo.Found && len(res.Posts) > 0 {
		rep.optional("page_info")
	}
	return res, rep
}

func hasFeed(parts []gjson.Result) bool {
	for _, p := range parts {
		for _, c := range timelineConnections {
			if Find(p, c, "Story").Exists() {
				return true
			}
		}
	}
	return false
}

// allNodesNull reports that Facebook answered that what was asked for isn't
// there: a null in its place. An answer without it says nothing.
func allNodesNull(parts []gjson.Result) bool {
	null := false
	for _, p := range parts {
		for _, k := range []string{"node", "user", "page"} {
			if v := p.Get("data").Get(k); v.Exists() {
				if v.Type != gjson.Null {
					return false
				}
				null = true
			}
		}
	}
	return null
}

func story(n *Node, all []*Node, pageID int64, baseURL string) (PostBundle, Report) {
	var rep Report
	v := n.V
	skip := []string{"Story", "Comment"}

	accounts := storyAccounts(v, pageID)
	postID := ownPostID(v, accounts)
	if postID == 0 {
		postID = Int64(FindWhere(v, "post_id", func(r gjson.Result) bool { return isPostID(Int64(r), accounts) }, skip...))
	}
	fbs := storyFeedback(n, all, skip)
	// The first number given as the post's id, an account's or not.
	given := ownPostID(v, nil)
	if given == 0 {
		given = Int64(Find(v, "post_id", skip...))
	}
	if postID == 0 {
		if given == 0 {
			rep.missing("story.post_id")
			return PostBundle{}, rep
		}
		// The story names only an account where its post id belongs. Its
		// feedback names the post it is about; without one there is no post
		// to file it under, and as the response is otherwise fine, the story
		// is left out and counted, not drift.
		for _, fb := range fbs {
			if id, comment := FeedbackTarget(fb.Get("id").String()); comment == 0 && isPostID(id, accounts) {
				postID = id
				break
			}
		}
		if postID == 0 {
			rep.optional("story.post_id_is_account")
			return PostBundle{}, rep
		}
		rep.optional("story.post_id_from_feedback")
	}
	created := Unix(First(v, "creation_time", "comet_sections.context_layout.story.comet_sections.metadata.0.story.creation_time"))
	if created == nil {
		created = Unix(Find(v, "creation_time", skip...))
	}
	if created == nil {
		rep.missing("story.creation_time")
		return PostBundle{}, rep
	}

	p := &fbv1.Post{
		PostId:    postID,
		PageId:    pageID,
		CreatedAt: created,
		StoryId:   v.Get("id").String(),
		Status:    fbv1.PostStatus_POST_STATUS_VISIBLE,

		RefiledFromPage: given == pageID,
	}
	p.Permalink = First(v, "permalink_url", "url", "comet_sections.context_layout.story.comet_sections.metadata.0.story.url").String()
	if p.Permalink == "" {
		p.Permalink = Find(v, "permalink_url", skip...).String()
	}
	if p.Permalink == "" {
		rep.optional("story.permalink")
		p.Permalink = strings.TrimRight(baseURL, "/") + "/" + strconv.FormatInt(pageID, 10) + "/posts/" + strconv.FormatInt(postID, 10)
	}

	hasText := func(r gjson.Result) bool { return r.Get("text").Exists() }
	msg := First(v, "message", "comet_sections.content.story.message")
	if !hasText(msg) {
		msg = FindWhere(v, "message", hasText, skip...)
	}
	if msg.IsObject() {
		p.Text = msg.Get("text").String()
		p.TextRanges = Ranges(msg.Get("ranges"))
	} else if msg.Type == gjson.String {
		p.Text = msg.Str
	}
	p.Hashtags = Hashtags(p.Text, p.TextRanges)

	// The first actor is the author; any others are co-authors (a post
	// made together, or "with" other accounts).
	if actors := First(v, "actors", "comet_sections.context_layout.story.comet_sections.actor_photo.story.actors"); actors.IsArray() {
		for i, a := range actors.Array() {
			act := &fbv1.Actor{Id: a.Get("id").String(), Name: a.Get("name").String(),
				Url: a.Get("url").String(), Type: a.Get("__typename").String()}
			switch {
			case i == 0:
				p.AuthorId, p.AuthorName, p.AuthorUrl, p.AuthorType = act.Id, act.Name, act.Url, act.Type
			case act.Id != "" || act.Url != "":
				p.Coauthors = append(p.Coauthors, act)
			}
		}
	}

	applyFeedback(p, fbs, &rep)
	if p.ViewCount == nil {
		if vc := First(v, "video_view_count", "play_count"); vc.Exists() {
			c := Int64(vc)
			p.ViewCount = &c
		} else if vc := Find(v, "play_count", skip...); vc.Exists() {
			c := Int64(vc)
			p.ViewCount = &c
		}
	}

	// Shared post: a Story owned by this one with another id (a nested
	// copy of this story carries its id and is not a share).
	for _, x := range all {
		if x.Typename == "Story" && x.V.Get("id").String() != "" && !copyOf(x, n) && ownedBy(x, n) {
			if sid := ownPostID(x.V, storyAccounts(x.V, pageID)); sid != 0 {
				p.SharedPostId = &sid
			}
			p.SharedPostUrl = firstOf(x.All(), "permalink_url", "url").String()
			// Its owner: the page or profile that posted it.
			if a := firstOf(x.All(), "actors.0", "comet_sections.context_layout.story.comet_sections.actor_photo.story.actors.0"); a.IsObject() {
				p.SharedOwnerId = a.Get("id").String()
				p.SharedOwnerUrl = First(a, "url", "profile_url").String()
				p.SharedOwnerType = a.Get("__typename").String()
			}
			break
		}
	}

	if pin := Find(v, "is_pinned", skip...); pin.Exists() {
		b := pin.Bool()
		p.IsPinned = &b
	}
	if paid := Find(v, "is_paid_partnership", skip...); paid.Exists() && paid.Bool() {
		t := true
		p.IsPaidPartnership = &t
	} else if bc := Find(v, "branded_content_post_info", skip...); bc.IsObject() {
		t := true
		p.IsPaidPartnership = &t
	}

	// Media and links.
	reel := strings.Contains(p.Permalink, "/reel/")
	owner := Owner{Type: "post", ID: postID, PostID: postID, PageID: pageID, Reel: reel}
	var media []*fbv1.Media
	var captions []CaptionRef
	photos, videos := 0, 0
	seenFile := map[string]bool{} // media without an id, in a copy of their story
	for _, x := range ownMedia(all, func(x *Node) bool { return ownedBy(x, n) }) {
		switch x.typename {
		case "Photo":
			photos++
		case "Video":
			videos++
			for _, c := range x.copies {
				captions = append(captions, CaptionRefs(c)...)
			}
		}
		for _, m := range x.files(owner) {
			if seenFile[m.MediaId] {
				continue
			}
			seenFile[m.MediaId] = true
			media = append(media, m)
			if m.Variant == "original" || m.Variant == "sd" || m.Variant == "link_preview" {
				p.MediaIds = append(p.MediaIds, m.MediaId)
			}
		}
	}
	// Links: under the story and under its nested copies, once each.
	roots := n.All()
	for _, x := range all {
		if x != n && copyOf(x, n) && ownedBy(x, n) {
			roots = append(roots, x.All()...)
		}
	}
	seenLink := map[string]bool{}
	for _, root := range roots {
		for _, att := range FindAll(root, "attachments", skip...) {
			att.ForEach(func(_, a gjson.Result) bool {
				if l := linkAttachment(a); l != nil && !seenLink[l.Url] {
					seenLink[l.Url] = true
					p.Links = append(p.Links, l)
				} else if fl := facebookLink(a); fl != "" && !seenLink[fl] {
					seenLink[fl] = true
					p.FacebookLinks = append(p.FacebookLinks, fl)
				}
				return true
			})
		}
	}

	p.Type = postType(v, p, photos, videos, reel)
	return PostBundle{Post: p, Media: media, Captions: dedupeCaptions(captions)}, rep
}

// storyAccounts are the numbers of the accounts a story belongs to: the page
// it was read from, its authors, and the account its story id names. An id
// on Facebook names one object, so none of them is ever a post's.
func storyAccounts(v gjson.Result, pageID int64) []int64 {
	out := []int64{pageID, accountFromStoryID(v.Get("id").String())}
	for _, a := range First(v, "actors", "comet_sections.context_layout.story.comet_sections.actor_photo.story.actors").Array() {
		out = append(out, Int64(a.Get("id")))
	}
	return out
}

func isPostID(id int64, accounts []int64) bool { return id != 0 && !slices.Contains(accounts, id) }

// ownPostID is the post id a story gives itself, in its post_id or in its
// story id: the first that isn't one of accounts, 0 if there is none.
func ownPostID(v gjson.Result, accounts []int64) int64 {
	for _, id := range []int64{Int64(v.Get("post_id")), PostIDFromStoryID(v.Get("id").String())} {
		if isPostID(id, accounts) {
			return id
		}
	}
	return 0
}

// storyFeedback is every Feedback node owned by story n, or by a copy of it
// nested inside (Facebook repeats the story under comet_sections.feedback,
// and puts the reaction counts there).
func storyFeedback(n *Node, all []*Node, skip []string) []gjson.Result {
	var fbs []gjson.Result
	for _, x := range all {
		if x.Typename == "Feedback" && ownedBy(x, n) {
			fbs = append(fbs, x.All()...)
		}
	}
	for _, path := range ufiFeedbackPaths {
		if f := n.V.Get(path); f.IsObject() {
			fbs = append(fbs, f)
		}
	}
	if len(fbs) == 0 {
		if f := Find(n.V, "feedback", skip...); f.IsObject() {
			fbs = append(fbs, f)
		}
	}
	return fbs
}

// ufiFeedbackPaths are where a story's own feedback (reactions, counts)
// sits under its nested copies, whatever those copies are typed.
var ufiFeedbackPaths = []string{
	"comet_sections.feedback.story.story_ufi_container.story.feedback_context.feedback_target_with_context.comet_ufi_summary_and_actions_renderer.feedback",
	"comet_sections.feedback.story.feedback_context.feedback_target_with_context.comet_ufi_summary_and_actions_renderer.feedback",
	"comet_sections.feedback.story.story_ufi_container.story.feedback_context.feedback_target_with_context.ufi_renderer.feedback",
}

// copyOf reports whether x is a nested copy of story n: a Story with n's id.
func copyOf(x, n *Node) bool {
	id := n.V.Get("id").String()
	return x.Typename == "Story" && id != "" && x.V.Get("id").String() == id
}

// ownedBy reports whether node x belongs to story n: its nearest
// owner is n, or a Story nested in n with n's id (a copy of n, not a shared
// post), with no Comment in between.
func ownedBy(x, n *Node) bool {
	id := n.V.Get("id").String()
	for p := x.Parent; p != nil; p = p.Parent {
		switch {
		case p == n:
			return true
		case p.Typename == "Comment":
			return false
		case p.Typename == "Story" && (id == "" || p.V.Get("id").String() != id):
			return false
		}
	}
	return false
}

func applyFeedback(p *fbv1.Post, fbs []gjson.Result, rep *Report) {
	if len(fbs) == 0 {
		rep.optional("story.feedback")
		return
	}
	exact := false // p.Reactions.Total is an exact count
	for _, fb := range fbs {
		if p.FeedbackId == "" {
			p.FeedbackId = fb.Get("id").String()
		}
		if r := Reactions(fb); r.Total > 0 || First(fb, "reaction_count", "reactors").Exists() {
			p.Reactions, exact = mergeReactions(p.Reactions, exact, r, exactReactionTotal(fb))
		}
		if p.CommentCount == nil {
			if c := First(fb, "comment_rendering_instance.comments.total_count",
				"comments_count_summary_renderer.feedback.comment_rendering_instance.comments.total_count",
				"total_comment_count", "comment_count.total_count", "comments.total_count"); c.Exists() {
				v := Int64(c)
				p.CommentCount = &v
			}
		}
		if p.ShareCount == nil {
			if s := First(fb, "share_count.count", "i18n_share_count", "share_count"); s.Exists() {
				v := Int64(s)
				p.ShareCount = &v
			}
		}
		if p.ViewCount == nil {
			if s := First(fb, "video_view_count", "video_view_count_renderer.feedback.video_view_count", "play_count"); s.Exists() {
				v := Int64(s)
				p.ViewCount = &v
			}
		}
	}
	if p.Reactions == nil {
		rep.optional("story.reactions")
		p.Reactions = &fbv1.Reactions{ByType: map[string]int64{}}
	}
	if p.CommentCount == nil {
		rep.optional("story.comment_count")
	}
}

// exactReactionTotal reports whether a Feedback carries an exact reaction
// count (not only a breakdown or a "1.2K" label).
func exactReactionTotal(fb gjson.Result) bool {
	return Int64(First(fb, "reaction_count.count", "reactors.count", "reaction_count")) > 0
}

// mergeReactions keeps the first reactions found, except that an exact
// total replaces a partial one (a breakdown sum, or a label). The
// breakdown is kept from whichever node has one.
func mergeReactions(cur *fbv1.Reactions, curExact bool, r *fbv1.Reactions, rExact bool) (*fbv1.Reactions, bool) {
	switch {
	case cur == nil || cur.Total == 0:
		return r, rExact
	case rExact && !curExact:
		if len(r.ByType) == 0 && len(cur.ByType) > 0 {
			var sum int64
			for _, n := range cur.ByType {
				sum += n
			}
			r.ByType, r.Complete = cur.ByType, sum == r.Total
		}
		return r, true
	}
	return cur, curExact
}

// attachmentURL returns an attachment's link target, unwrapped from
// l.facebook.com, and the attachment object it was read from.
func attachmentURL(a gjson.Result) (string, gjson.Result) {
	att := First(a, "styles.attachment", "attachment", "style_type_renderer.attachment")
	if !att.Exists() {
		att = a
	}
	raw := First(att, "story_attachment_link_renderer.attachment.web_link.url", "web_link.url", "url", "target.url").String()
	if raw == "" {
		return "", att
	}
	return unwrapLinkShim(raw), att
}

// facebookLink returns an attachment's link when it points into
// facebook.com (a page, a profile, a post), "" otherwise.
func facebookLink(a gjson.Result) string {
	raw, _ := attachmentURL(a)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || !IsFacebookSite(u.Hostname()) {
		return ""
	}
	return raw
}

// IsFacebookSite reports facebook.com, its subdomains (www, m, web,
// mbasic) and fb.com: hosts whose paths name pages, profiles and posts.
// Not the CDN, nor l.facebook.com (a link shim, unwrapped first).
func IsFacebookSite(h string) bool {
	h = strings.ToLower(strings.TrimSuffix(h, "."))
	switch {
	case h == "l.facebook.com" || h == "lm.facebook.com":
		return false
	case h == "facebook.com" || strings.HasSuffix(h, ".facebook.com"):
		return true
	case h == "fb.com" || h == "www.fb.com":
		return true
	}
	return false
}

func linkAttachment(a gjson.Result) *fbv1.LinkAttachment {
	raw, att := attachmentURL(a)
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || isFacebookHost(u.Hostname()) {
		return nil
	}
	return &fbv1.LinkAttachment{
		Url:         raw,
		Title:       First(att, "title_with_entities.text", "title", "name").String(),
		Description: First(att, "description.text", "description").String(),
		Source:      First(att, "source.text", "source").String(),
		ImageUrl:    First(att, "media.image.uri", "media.large_share_image.uri").String(),
	}
}

func unwrapLinkShim(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	if (u.Hostname() == "l.facebook.com" || u.Hostname() == "lm.facebook.com") && u.Path == "/l.php" {
		if t := u.Query().Get("u"); t != "" {
			return t
		}
	}
	return raw
}

func isFacebookHost(h string) bool {
	h = strings.ToLower(h)
	return h == "facebook.com" || strings.HasSuffix(h, ".facebook.com") || h == "fb.com" || strings.HasSuffix(h, ".fbcdn.net") || h == "fb.watch"
}

func postType(v gjson.Result, p *fbv1.Post, photos, videos int, reel bool) fbv1.PostType {
	if live := Find(v, "is_live_streaming", "Story", "Comment"); live.Bool() {
		return fbv1.PostType_POST_TYPE_LIVE
	}
	if ev := Find(v, "event", "Story", "Comment"); ev.IsObject() && ev.Get("__typename").String() == "Event" {
		return fbv1.PostType_POST_TYPE_EVENT
	}
	switch {
	case reel:
		return fbv1.PostType_POST_TYPE_REEL
	case videos > 0:
		return fbv1.PostType_POST_TYPE_VIDEO
	case photos > 1:
		return fbv1.PostType_POST_TYPE_ALBUM
	case photos == 1:
		return fbv1.PostType_POST_TYPE_PHOTO
	case p.SharedPostId != nil || p.SharedPostUrl != "":
		return fbv1.PostType_POST_TYPE_SHARE
	case len(p.Links) > 0:
		return fbv1.PostType_POST_TYPE_LINK
	default:
		return fbv1.PostType_POST_TYPE_STATUS
	}
}
