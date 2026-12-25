// Package fbref names Facebook accounts the way fbs refers to them, "id:<n>"
// or "v:<username>", and reads those references out of ids, usernames, links
// and text.
package fbref

import (
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
)

// ID is the reference of a numeric Facebook id: "id:<n>", or "" when s
// is not a positive id written without leading zeros.
func ID(s string) string {
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != s {
		return ""
	}
	return "id:" + s
}

// reserved are first path segments of facebook.com that never name a page
// or profile.
var reserved = map[string]bool{}

func init() {
	for _, s := range strings.Fields(`about ads adsmanager ajax apps bookmarks business campaign careers checkpoint
		comment commerce communitystandards dialog directory donate events facebook fbml friends fundraisers games
		gaming groups hashtag help home home.php l.php latest legal lite live login login.php logout.php marketplace me
		media mbasic messages mobile notes notifications offers page pages people permalink.php photo photo.php photos
		places plugins policies policy.php privacy profile.php r.php recover reel reels reg saved search settings share
		sharer sharer.php shops stories story.php terms tr video video.php videos watch www`) {
		reserved[s] = true
	}
}

// minVanity is the shortest username Facebook allows.
const minVanity = 5

// Vanity is the reference of a page or profile username: "v:<name>",
// "id:<n>" for one written in digits, "" for anything else.
func Vanity(s string) string {
	s = strings.ToLower(s)
	if len(s) < minVanity || len(s) > 100 || reserved[s] || strings.Trim(s, ".") == "" {
		return ""
	}
	digits := true
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
		case r == '.' || r == '-' || r == '_' || (r >= 'a' && r <= 'z'):
			digits = false
		default:
			return ""
		}
	}
	if digits {
		return ID(s)
	}
	return "v:" + s
}

// URL returns the account reference a facebook.com link names: its
// profile or page (also for a link to one of its posts or photos), or ""
// when the link names none (groups, events, hashtags, search, share links,
// other sites). Links through l.facebook.com are unwrapped first.
func URL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if h := strings.ToLower(u.Hostname()); (h == "l.facebook.com" || h == "lm.facebook.com") && u.Path == "/l.php" {
		if t := u.Query().Get("u"); t != "" && t != raw {
			return URL(t)
		}
		return ""
	}
	if !parse.IsFacebookSite(u.Hostname()) {
		return ""
	}
	seg := strings.Split(strings.Trim(u.EscapedPath(), "/"), "/")
	for i, s := range seg {
		if v, err := url.PathUnescape(s); err == nil {
			seg[i] = v
		}
	}
	if len(seg) == 0 || seg[0] == "" {
		return ""
	}
	first := strings.ToLower(seg[0])
	switch first {
	case "profile.php", "permalink.php", "story.php":
		// The account (the post's owner, for a post link) is the id.
		return ID(u.Query().Get("id"))
	case "people", "pages":
		// /people/<name>/<id>, /pages/<name>/<id>
		if len(seg) >= 3 {
			return ID(seg[2])
		}
		return ""
	case "p":
		// /p/<Name>-<id>: a page's address before it chose a username.
		if len(seg) >= 2 {
			if i := strings.LastIndexByte(seg[1], '-'); i >= 0 {
				return ID(seg[1][i+1:])
			}
		}
		return ""
	}
	return Vanity(seg[0])
}

// textLink finds facebook.com links written in text. A link ends at the
// first character no URL has unescaped, so text written right after it
// (Arabic, Kurdish, a bracket) is not taken for its path.
var textLink = regexp.MustCompile(`(?i)\b(?:https?://)?(?:[a-z0-9-]+\.)?(?:facebook|fb)\.com/[A-Za-z0-9._~/?#@!$&*+,;=%:-]+`)

// InText returns the references of the facebook.com links in text, once
// each.
func InText(text string) []string {
	if !strings.Contains(strings.ToLower(text), ".com/") {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	for _, m := range textLink.FindAllString(text, -1) {
		m = strings.TrimRight(m, ".,;:!?…")
		if ref := URL(m); ref != "" && !seen[ref] {
			seen[ref] = true
			out = append(out, ref)
		}
	}
	return out
}

var digits = regexp.MustCompile(`[0-9]+`)

// InLink returns every reference by which link could name an account: the
// account whose profile, page or post it is, and each number in it (a photo
// link carries its owner's in "set=pb.<n>.-1"). Most of those numbers are
// posts' or photos'. An ID on Facebook names one object, so they do no harm
// to a caller that looks for a known account; others want URL.
func InLink(link string) []string {
	var out []string
	add := func(ref string) {
		if ref != "" && !slices.Contains(out, ref) {
			out = append(out, ref)
		}
	}
	add(URL(link))
	for _, n := range digits.FindAllString(link, -1) {
		add(ID(n))
	}
	return out
}

// code is the ID Facebook gives a commenter in place of the number, a new
// one almost every day. A post's code looks the same.
var code = regexp.MustCompile(`pfbid[0-9A-Za-z]{4,}`)

// Code is the reference of an account by such a code, "id:pfbid...", with
// its capitals (two codes may differ in them alone); "" for anything else.
func Code(s string) string {
	if s == "" || code.FindString(s) != s {
		return ""
	}
	return "id:" + s
}

// CodesIn returns the references of the codes written in s, once each.
func CodesIn(s string) []string {
	var out []string
	for _, c := range code.FindAllString(s, -1) {
		if ref := "id:" + c; !slices.Contains(out, ref) {
			out = append(out, ref)
		}
	}
	return out
}

// Handle is the address name a facebook.com profile link holds, as written
// ("" for a link by number, or one that isn't a profile's).
func Handle(link string) string {
	u, err := url.Parse(link)
	if err != nil || u.Host == "" || !strings.HasSuffix(strings.ToLower(u.Hostname()), "facebook.com") {
		return ""
	}
	seg := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(seg) != 1 || seg[0] == "" || strings.Contains(seg[0], ".php") || notHandles[strings.ToLower(seg[0])] {
		return ""
	}
	return seg[0]
}

// notHandles are first path segments that aren't an account's address name.
var notHandles = map[string]bool{"people": true, "pages": true, "groups": true, "watch": true, "events": true,
	"photo": true, "photos": true, "story": true, "share": true, "reel": true, "hashtag": true, "search": true}

// AddressName is Handle for telling people apart: "" too for a number or a
// code in the name's place, which every account may have.
func AddressName(link string) string {
	h := Handle(link)
	if h == "" || Code(h) != "" || strings.Trim(h, "0123456789") == "" || strings.Trim(h, ".") == "" {
		return ""
	}
	return h
}

// Picture is the file name of a person's own picture, from its link; "" for
// a link without one and for the picture Facebook shows for people without
// their own: one of its site's files, or a file in the folder it keeps
// those pictures in. (That one goes by the folder's name as seen in links,
// which Facebook doesn't document. An erasure's look-up doesn't rely on it:
// it also leaves out a picture that several people have.)
func Picture(link string) string {
	u, err := url.Parse(link)
	if err != nil || strings.HasPrefix(strings.ToLower(u.Hostname()), "static.") ||
		strings.Contains(u.Path, "/rsrc.php/") || strings.Contains(u.Path, "/t1.30497-") {
		return ""
	}
	return parse.ImageFile(link)
}
