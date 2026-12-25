package gdpr

import (
	"slices"
	"strconv"
	"strings"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
)

// D-098 (the owner, 20 Dec): an erased account's content is kept, with its
// ID replaced by the account's replacement ID and nothing that describes
// it (name, handle, link, picture) next to it. The functions below apply
// that to crawled items before they are published or stored; each takes a
// Suppression that holds the keys involved (the crawlers' full set, or
// what Guard looked up).

// AccountKey is the AuthorKey of an account by numeric id (a page's or a
// profile's); nil for 0 or a stand-in number.
func AccountKey(secret []byte, id int64) []byte {
	if id <= 0 {
		return nil
	}
	return AuthorKey(secret, strconv.FormatInt(id, 10))
}

// IsReplacement reports whether id is a replacement ID rather than a
// Facebook id.
func IsReplacement(id string) bool {
	return len(id) > len(replacementPrefix) && id[:len(replacementPrefix)] == replacementPrefix
}

const replacementPrefix = "fb:account:erased:"

// ReplaceAuthor puts the replacement in place of an erased comment author:
// the comment and its text stay; the author keeps only the replacement,
// the author key and the type.
func ReplaceAuthor(c *fbv1.Comment, replacement string) {
	a := c.GetAuthor()
	c.Author = &fbv1.Author{Id: replacement, AuthorKey: a.GetAuthorKey(), Type: a.GetType()}
}

// ReplaceMentions puts the replacement in place of erased accounts mentioned
// in text ranges; keys are rs's MentionedKeys. The text and the offsets
// stay; the mention's link and name go.
func ReplaceMentions(s *Suppression, rs []*fbv1.TextRange, keys [][]byte) {
	for i, r := range rs {
		if i >= len(keys) {
			return
		}
		if rep := s.Replacement(keys[i]); rep != "" {
			r.EntityId, r.Url, r.Name = rep, "", ""
		} else if s.AuthorSuppressed(keys[i]) {
			ScrubMentions([]*fbv1.TextRange{r})
		}
	}
}

// ReplaceActors puts the replacement in place of erased co-authors; keys
// are as's ActorKeys.
func ReplaceActors(s *Suppression, as []*fbv1.Actor, keys [][]byte) []*fbv1.Actor {
	kept := as[:0]
	for i, a := range as {
		if i < len(keys) && s.AuthorSuppressed(keys[i]) {
			rep := s.Replacement(keys[i])
			if rep == "" {
				continue
			}
			a = &fbv1.Actor{Id: rep, Type: a.Type}
		}
		kept = append(kept, a)
	}
	return kept
}

// Erased applies D-098 to items with the crawlers' or Guard's suppression
// set and the author key secret.
type Erased struct {
	S   *Suppression
	Key []byte
	// Pages also puts an erased account's stand-in number (SyntheticID) in
	// place of its id as the page of its posts, their comments and media:
	// what fbs stores. The crawlers leave page ids alone (tasks route by
	// them); the persister applies it.
	Pages bool
}

// RefKeys are the keys of an account reference: RefKey, and for an address
// name ("v:<name>") also its HandleKey.
func RefKeys(secret []byte, ref string) [][]byte {
	keys := [][]byte{RefKey(secret, ref)}
	if name, ok := strings.CutPrefix(ref, "v:"); ok {
		keys = append(keys, HandleKey(name))
	}
	return keys
}

// linkKeys are the keys of the accounts a facebook.com link could name.
func (e Erased) linkKeys(link string) [][]byte {
	var keys [][]byte
	for _, ref := range append(fbref.InLink(link), fbref.CodesIn(link)...) {
		keys = append(keys, RefKeys(e.Key, ref)...)
	}
	return keys
}

// authorKeys are the keys by which an author is known under any ID: their
// address name's and their picture's. None for the page the item is on: it
// is collected, so never taken for a person.
func (e Erased) authorKeys(id, name, link, picture string, page int64) [][]byte {
	if page > 0 && id == strconv.FormatInt(page, 10) {
		return nil
	}
	return [][]byte{HandleKey(fbref.AddressName(link)), PictureKey(e.Key, picture, name)}
}

// actorKeys are as's ActorKeys, with a co-author's HandleKey in place of
// their ID's key when that is what is erased.
func (e Erased) actorKeys(as []*fbv1.Actor) [][]byte {
	keys := ActorKeys(e.Key, as)
	for i, a := range as {
		if k := HandleKey(fbref.AddressName(a.Url)); !IsReplacement(a.Id) && !e.S.AuthorSuppressed(keys[i]) && e.S.AuthorSuppressed(k) {
			keys[i] = k
		}
	}
	return keys
}

// sharedOwnerKeys are the keys of the owner of the post p shares: its id's
// and its profile link's.
func (e Erased) sharedOwnerKeys(p *fbv1.Post) [][]byte {
	keys := e.linkKeys(p.SharedOwnerUrl)
	if p.SharedOwnerId != "" && !IsReplacement(p.SharedOwnerId) {
		keys = append(keys, AuthorKey(e.Key, p.SharedOwnerId))
	}
	return keys
}

// erased returns the first of keys that is an erased account's, nil if none.
func (e Erased) erased(keys [][]byte) []byte {
	if i := slices.IndexFunc(keys, e.S.AuthorSuppressed); i >= 0 {
		return keys[i]
	}
	return nil
}

// share takes an erased account out of what p says of the post it shares:
// the owner gives way to the replacement, and the link goes when it is that
// owner's post's or names an erased account itself (it holds the handle or
// the number). The shared post's id stays: the post is kept. The same link
// among p's attachments goes too.
func (e Erased) share(p *fbv1.Post) {
	link := p.SharedPostUrl
	if k := e.erased(e.sharedOwnerKeys(p)); k != nil {
		p.SharedOwnerId, p.SharedOwnerUrl, p.SharedPostUrl = e.S.Replacement(k), "", ""
	} else if e.erased(e.linkKeys(link)) != nil {
		p.SharedPostUrl = ""
	}
	p.FacebookLinks = slices.DeleteFunc(p.FacebookLinks, func(l string) bool {
		return l == link && p.SharedPostUrl == "" || e.erased(e.linkKeys(l)) != nil
	})
}

// PostKeys returns the keys Post looks up: the page's, the author's, the
// shared post's owner's, the co-authors', the mentioned accounts' and those
// of the accounts its facebook.com links name (authors and owners also by
// their address name).
func (e Erased) PostKeys(p *fbv1.Post) [][]byte {
	keys := [][]byte{AccountKey(e.Key, p.PageId)}
	if p.AuthorId != "" && !IsReplacement(p.AuthorId) {
		keys = append(keys, AuthorKey(e.Key, p.AuthorId))
	}
	keys = append(keys, e.authorKeys(p.AuthorId, "", p.AuthorUrl, "", p.PageId)...)
	for _, a := range p.Coauthors {
		keys = append(keys, HandleKey(fbref.AddressName(a.Url)))
	}
	keys = append(keys, e.sharedOwnerKeys(p)...)
	for _, l := range append([]string{p.SharedPostUrl}, p.FacebookLinks...) {
		keys = append(keys, e.linkKeys(l)...)
	}
	keys = append(keys, ActorKeys(e.Key, p.Coauthors)...)
	return append(keys, MentionedKeys(e.Key, p.TextRanges)...)
}

// Post replaces erased accounts in a post: its page (by the page's
// stand-in number), its author, the shared post's owner, its co-authors
// and the accounts it mentions. Links to an erased account go.
func (e Erased) Post(p *fbv1.Post) {
	known := e.authorKeys(p.AuthorId, "", p.AuthorUrl, "", p.PageId)
	if rep := e.S.Replacement(AccountKey(e.Key, p.PageId)); rep != "" && e.Pages {
		p.PageId = SyntheticID(rep)
	}
	// An entry without a replacement (made before D-098 and not migrated,
	// or in a test) clears the id instead.
	if !IsReplacement(p.AuthorId) {
		if k := e.erased(append([][]byte{AuthorKey(e.Key, p.AuthorId)}, known...)); k != nil {
			p.AuthorId, p.AuthorName, p.AuthorUrl = e.S.Replacement(k), "", ""
		}
	}
	e.share(p)
	p.Coauthors = ReplaceActors(e.S, p.Coauthors, e.actorKeys(p.Coauthors))
	ReplaceMentions(e.S, p.TextRanges, MentionedKeys(e.Key, p.TextRanges))
}

// CommentKeys returns the keys Comment looks up: the page's, the author's
// (its author key, address name and picture) and the mentioned people's.
func (e Erased) CommentKeys(c *fbv1.Comment) [][]byte {
	a := c.GetAuthor()
	keys := append([][]byte{AccountKey(e.Key, c.PageId), a.GetAuthorKey()},
		e.authorKeys(a.GetId(), a.GetName(), a.GetUrl(), a.GetAvatarUrl(), c.PageId)...)
	return append(keys, MentionedKeys(e.Key, c.TextRanges)...)
}

// Comment replaces erased accounts in a comment: its page, its author and
// the people it mentions. A comment redacted before D-098 stays as it is.
//
// An erased person comes back under an ID nobody has named yet (D-127), so
// an author is also known by their address name, or by their picture and
// display name together. Such a comment keeps nothing of that ID: its
// author key is the replacement's.
func (e Erased) Comment(c *fbv1.Comment) {
	a := c.GetAuthor()
	known := e.authorKeys(a.GetId(), a.GetName(), a.GetUrl(), a.GetAvatarUrl(), c.PageId)
	if rep := e.S.Replacement(AccountKey(e.Key, c.PageId)); rep != "" && e.Pages {
		c.PageId = SyntheticID(rep)
	}
	if c.Redacted {
		return
	}
	if k := a.GetAuthorKey(); e.S.AuthorSuppressed(k) {
		ReplaceAuthor(c, e.S.Replacement(k))
	} else if rep := e.S.Replacement(e.erased(known)); rep != "" && !IsReplacement(a.GetId()) {
		ReplaceAuthor(c, rep)
		c.Author.AuthorKey = AuthorKey(e.Key, rep)
	}
	ReplaceMentions(e.S, c.TextRanges, MentionedKeys(e.Key, c.TextRanges))
}

// Page reports whether an account's profile may be stored or sent: never
// an erased account's.
func (e Erased) Page(id int64) bool {
	return !e.S.AuthorSuppressed(AccountKey(e.Key, id))
}

// MediaKeys returns the keys Media looks up: the page's, the owning
// account's and the author's.
func (e Erased) MediaKeys(m *fbv1.Media) [][]byte {
	return [][]byte{AccountKey(e.Key, m.PageId), e.ownerKey(m), m.AuthorKey}
}

// ownerKey is the key of the account that owns media (a page's or a
// commenter's picture), nil for media owned by a post or comment.
func (e Erased) ownerKey(m *fbv1.Media) []byte {
	if m.OwnerType != "page" && m.OwnerType != "account" {
		return nil
	}
	return AccountKey(e.Key, m.OwnerId)
}

// Media reports whether media may be kept: an erased account's profile
// pictures and banners never are; its content's media is (with Pages, under
// its page's stand-in number).
func (e Erased) Media(m *fbv1.Media) bool {
	if ProfileImage(m.Kind) && (e.S.AuthorSuppressed(m.AuthorKey) || e.S.AuthorSuppressed(AccountKey(e.Key, m.PageId)) ||
		e.S.AuthorSuppressed(e.ownerKey(m))) {
		return false
	}
	if rep := e.S.Replacement(AccountKey(e.Key, m.PageId)); rep != "" && e.Pages {
		m.PageId = SyntheticID(rep)
	}
	return true
}

// ProfileImage reports a profile picture or banner kind.
func ProfileImage(k fbv1.MediaKind) bool {
	return k == fbv1.MediaKind_MEDIA_KIND_PROFILE_PIC || k == fbv1.MediaKind_MEDIA_KIND_COVER
}
