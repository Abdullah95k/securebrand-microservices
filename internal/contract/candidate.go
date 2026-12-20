package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/relevance"
)

// TopicCandidate is the contract's one hand-off for accounts any discovery
// source finds (registry/topics.yaml). The platform creates it.
const TopicCandidate = "discovery.candidate.v1"

// candidatePlatforms maps the networks fbs reads in links to the other
// collectors' platforms in the contract's registry. X, Telegram and Threads
// are reserved there, with no collector: their links stay on the page.
var candidatePlatforms = map[string]string{"instagram": "ig", "tiktok": "tt", "youtube": "yt"}

// CollectorPlatform maps the registry's collectors to their platforms
// (registry/platforms.yaml).
var CollectorPlatform = map[string]string{"fbs": "fb", "igs": "ig", "tks": "tt", "yts": "yt"}

// channelID is a YouTube channel's own ID, which is case-sensitive and the
// account's native ID, unlike a handle.
var channelID = regexp.MustCompile(`^UC[0-9A-Za-z_-]{22}$`)

// textLink finds links written in text, with or without their scheme.
var textLink = regexp.MustCompile(`(?i)(?:https?://)?(?:www\.|m\.)?(?:instagram\.com|instagr\.am|tiktok\.com|youtube\.com|youtu\.be)/[^\s"'<>()]+`)

// Candidates are the accounts on the other platforms a batch names: each
// page's links elsewhere (SOURCE_PROFILE_LINK) and the links in posts and
// comments (SOURCE_LINK_IN_CONTENT), each account once per item. A link to
// a post or a video names no account and is left out. Their outcome is
// PENDING: the other platform's collector decides.
func Candidates(b Batch, m Meta) []Event {
	var out []Event
	for _, pg := range b.Pages {
		if pg.PageId == 0 {
			continue
		}
		var links []string
		for _, l := range pg.SocialLinks {
			links = append(links, l.Url)
		}
		out = append(out, candidates(m, links, discoveryv1.Source_SOURCE_PROFILE_LINK, m.pageAccount(pg.PageId), pg.Url,
			"profile_links", nil, pg.Obs, func() *contentv1.Relevance { return relevance.Page(pg).Proto() })...)
	}
	for _, p := range b.Posts {
		links := rangeLinks(p.TextRanges)
		for _, l := range p.Links {
			links = append(links, l.Url)
		}
		links = append(links, textLink.FindAllString(p.Text, -1)...)
		out = append(out, candidates(m, links, discoveryv1.Source_SOURCE_LINK_IN_CONTENT, PostID(p.PostId), p.Permalink,
			"post", exactTime(p.CreatedAt), p.Obs, func() *contentv1.Relevance { return relevance.Text(p.Text).Proto() })...)
	}
	for _, c := range b.Comments {
		if c.Redacted || c.Status == fbv1.CommentStatus_COMMENT_STATUS_DELETED {
			continue
		}
		links := rangeLinks(c.TextRanges)
		for _, a := range c.Attachments {
			links = append(links, a.Url)
		}
		links = append(links, textLink.FindAllString(c.Text, -1)...)
		out = append(out, candidates(m, links, discoveryv1.Source_SOURCE_LINK_IN_CONTENT, CommentID(c.CommentId), c.Url,
			"comment", exactTime(c.CreatedAt), c.Obs, func() *contentv1.Relevance { return relevance.Text(c.Text).Proto() })...)
	}
	return out
}

func rangeLinks(rs []*fbv1.TextRange) []string {
	var out []string
	for _, r := range rs {
		if r.Url != "" {
			out = append(out, r.Url)
		}
	}
	return out
}

// candidates maps the links one item holds, each account once. Their
// relevance is the item's (the page that links to its own account
// elsewhere, the post or comment that links to one), worked out only when
// the item holds a candidate.
func candidates(m Meta, links []string, src discoveryv1.Source, contentID, itemURL, via string, at *contentv1.Time,
	o *fbv1.Observation, rel func() *contentv1.Relevance) []Event {
	var out []Event
	seen := map[string]bool{}
	var itemRel *contentv1.Relevance
	relDone := false
	for _, raw := range links {
		network, handle, norm := parse.SocialAccount(raw)
		target := candidatePlatforms[network]
		if target == "" || handle == "" {
			continue
		}
		key := CandidateKey(target, handle)
		if seen[key] {
			continue
		}
		seen[key] = true
		acc := &contentv1.AccountRef{Platform: target, Handle: handle, Url: norm}
		if target == "yt" && channelID.MatchString(handle) {
			acc.Handle, acc.NativeId, acc.Id = "", handle, target+":account:"+handle
		}
		c := &discoveryv1.Candidate{
			TargetPlatform: target,
			Account:        acc,
			FoundBy:        m.Collector,
			SourcePlatform: Platform,
			Source:         src,
			Evidence:       []*discoveryv1.Evidence{{ContentId: contentID, Url: itemURL, Via: via, ContentTime: at}},
			Outcome:        discoveryv1.Outcome_OUTCOME_PENDING,
		}
		if !relDone {
			itemRel, relDone = rel(), true
		}
		c.Relevance = itemRel
		h := hashOf(c) // what was seen, not when: a repeat sighting is unchanged
		id := "candidate:" + key + "|" + contentID
		c.EventId = CandidateEventID(id)
		c.FoundAt = timestamppb.New(observedAt(o))
		c.Provenance = &contentv1.Provenance{Collector: m.Collector, CollectorVersion: m.CollectorVersion,
			ParserVersion: parserVersion(m, o), Acquisition: m.Acquisition}
		out = append(out, Event{Topic: TopicCandidate, Key: key, ID: id, Hash: h, Msg: c})
	}
	return out
}

// CandidateKey is a candidate's message key, the target platform and the
// account (registry/topics.yaml): handles compared without case, a YouTube
// channel ID as it is.
func CandidateKey(target, account string) string {
	if target != "yt" || !channelID.MatchString(account) {
		account = strings.ToLower(account)
	}
	return target + ":" + account
}

// CandidateEventID is the event ID of a candidate, from what makes it one
// (its contract_state ID): the same sighting always has the same ID.
func CandidateEventID(id string) string {
	sum := sha256.Sum256([]byte("candidate|" + id))
	return hex.EncodeToString(sum[:16])
}

// CandidateEvent wraps a candidate fbs decided on (an outcome): id names
// the decision, so a repeat send has the same event ID.
func CandidateEvent(c *discoveryv1.Candidate, key, id string) Event {
	c.EventId = CandidateEventID(id)
	b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(c)
	sum := sha256.Sum256(b)
	return Event{Topic: TopicCandidate, Key: key, ID: id, Hash: sum[:], Msg: c}
}

// FacebookRef is the account reference of a Facebook account fbs knows by
// its reference (id:<n> or v:<vanity>) and, once read, its numeric ID.
func FacebookRef(ref string, id int64) *contentv1.AccountRef {
	r := &contentv1.AccountRef{Platform: Platform}
	switch {
	case strings.HasPrefix(ref, "v:"):
		r.Handle = strings.TrimPrefix(ref, "v:")
		r.Url = "https://www.facebook.com/" + r.Handle
	case strings.HasPrefix(ref, "id:") && id == 0:
		id, _ = strconv.ParseInt(strings.TrimPrefix(ref, "id:"), 10, 64)
	}
	if id > 0 {
		n := strconv.FormatInt(id, 10)
		r.Id, r.NativeId = AccountID(n), n
		if r.Url == "" {
			r.Url = "https://www.facebook.com/profile.php?id=" + n
		}
	}
	return r
}
