// Package emit publishes parsed entities on the public fb.* topics. It
// stamps each message with an Observation (deterministic content hash and
// event id) and applies the privacy rules (author pseudonymisation,
// suppression) before anything leaves the crawler.
package emit

import (
	"context"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/zeebo/xxh3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Source describes how entities were obtained.
type Source struct {
	JobID         string
	Query         string
	DocID         string
	ParserVersion uint32
	Mode          fbv1.CrawlMode
}

// Emitter publishes entities.
type Emitter struct {
	Producer     *kafka.Producer
	HMACKey      []byte
	Pseudonymize bool
	Suppression  *gdpr.Suppression
	Now          func() time.Time
}

func (e *Emitter) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now().UTC()
}

var marshal = proto.MarshalOptions{Deterministic: true}

// stamp computes the content hash over msg without its observation and
// sets a fresh Observation.
func (e *Emitter) stamp(src Source, entityKey string, msg proto.Message, set func(*fbv1.Observation)) {
	set(nil)
	b, _ := marshal.Marshal(hashable(msg))
	h := xxh3.Hash128(b).Bytes()
	ev := xxh3.Hash128(append([]byte(entityKey+"|"), h[:]...)).Bytes()
	var jobs []string
	if src.JobID != "" {
		jobs = []string{src.JobID}
	}
	set(&fbv1.Observation{
		EventId: hex.EncodeToString(ev[:]), ObservedAt: timestamppb.New(e.now()), JobIds: jobs,
		QueryName: src.Query, DocId: src.DocID, ParserVersion: src.ParserVersion, ContentHash: h[:], Mode: src.Mode,
	})
}

// erased applies D-098 with the crawlers' suppression set: page ids stay
// (tasks route by them; the persister replaces them).
func (e *Emitter) erased() gdpr.Erased { return gdpr.Erased{S: e.Suppression, Key: e.HMACKey} }

// PageErased reports whether a page is no longer crawled: an erased
// account's (D-098) or a page erased before D-098.
func (e *Emitter) PageErased(id int64) bool {
	return e.Suppression.PageSuppressed(id) || !e.erased().Page(id)
}

// Page publishes a page profile, except an erased account's (D-098: its
// profile is never stored again).
func (e *Emitter) Page(ctx context.Context, b *kafka.Batch, src Source, p *fbv1.Page) error {
	if !e.erased().Page(p.PageId) {
		return nil
	}
	e.stamp(src, "page:"+strconv.FormatInt(p.PageId, 10), p, func(o *fbv1.Observation) { p.Obs = o })
	return b.AddProto(ctx, topics.Page, strconv.FormatInt(p.PageId, 10), p)
}

// Post publishes a post and an engagement sample. A post of a page erased
// before D-098 is not published (a task already running when the erasure
// came); erased accounts in a post give way to their replacement IDs.
func (e *Emitter) Post(ctx context.Context, b *kafka.Batch, src Source, p *fbv1.Post) error {
	if e.Suppression.PageSuppressed(p.PageId) {
		return nil
	}
	if err := e.Suppression.KeepPosts(ctx, p); err != nil {
		return err
	}
	// Erased accounts first: their ids say which links go with them.
	e.erased().Post(p)
	if e.Pseudonymize {
		gdpr.ScrubMentions(p.TextRanges)
		e.pseudonymizePost(p)
	}
	e.stamp(src, "post:"+strconv.FormatInt(p.PostId, 10), p, func(o *fbv1.Observation) { p.Obs = o })
	key := strconv.FormatInt(p.PostId, 10)
	if err := b.AddProto(ctx, topics.Post, key, p); err != nil {
		return err
	}
	m := &fbv1.PostMetrics{
		PostId: p.PostId, PageId: p.PageId, PostCreatedAt: p.CreatedAt, CapturedAt: timestamppb.New(e.now()),
		Reactions: p.Reactions, CommentCount: p.CommentCount, ShareCount: p.ShareCount, ViewCount: p.ViewCount,
	}
	e.stamp(src, "post_metrics:"+key, m, func(o *fbv1.Observation) { m.Obs = o })
	return b.AddProto(ctx, topics.PostMetrics, key, m)
}

// PostStatus publishes that a stored post can't be read any more, or can
// again: a Post with its keys, the status and since when, and nothing else.
// The post's own ID goes in status_post_id, so that a persister that doesn't
// know such records passes them over (fb.v1.Post.status_only).
func (e *Emitter) PostStatus(ctx context.Context, b *kafka.Batch, src Source, p *fbv1.Post, status fbv1.PostStatus, since time.Time) error {
	if e.PageErased(p.PageId) {
		return nil
	}
	s := &fbv1.Post{PostId: p.PageId, PageId: p.PageId, CreatedAt: p.CreatedAt,
		Status: status, StatusOnly: true, StatusSince: timestamppb.New(since), StatusPostId: p.PostId}
	key := strconv.FormatInt(p.PostId, 10)
	e.stamp(src, "post-status:"+key, s, func(o *fbv1.Observation) { s.Obs = o })
	return b.AddProto(ctx, topics.Post, key, s)
}

// Comment applies privacy rules and publishes a comment. It returns false
// when the comment was redacted (its media must not be downloaded): a
// comment of a page erased before D-098 is not published at all, as its
// post isn't.
func (e *Emitter) Comment(ctx context.Context, b *kafka.Batch, src Source, c *fbv1.Comment) (bool, error) {
	if e.Suppression.PageSuppressed(c.PageId) {
		return false, nil
	}
	keep := e.Privatize(c)
	e.stamp(src, "comment:"+strconv.FormatInt(c.CommentId, 10), c, func(o *fbv1.Observation) { c.Obs = o })
	return keep, b.AddProto(ctx, topics.Comment, strconv.FormatInt(c.PostId, 10), c)
}

// CommentDeleted publishes that a known comment is no longer visible: a
// Comment with status DELETED and only its keys set. Its event id is the
// job's, so a comment deleted again after a re-sighting is a new event.
func (e *Emitter) CommentDeleted(ctx context.Context, b *kafka.Batch, src Source, c *fbv1.Comment) error {
	d := &fbv1.Comment{CommentId: c.CommentId, PostId: c.PostId, PageId: c.PageId, PostCreatedAt: c.PostCreatedAt,
		Depth: c.Depth, Status: fbv1.CommentStatus_COMMENT_STATUS_DELETED}
	e.stamp(src, "comment-deleted:"+strconv.FormatInt(c.CommentId, 10)+":"+src.JobID, d, func(o *fbv1.Observation) { d.Obs = o })
	return b.AddProto(ctx, topics.Comment, strconv.FormatInt(c.PostId, 10), d)
}

// pseudonymizePost clears the people a post names besides its text: the
// shared post's owner and co-authors who may be people. Pages stay.
func (e *Emitter) pseudonymizePost(p *fbv1.Post) {
	if (p.SharedOwnerId != "" || p.SharedOwnerUrl != "") && gdpr.PersonEntity(p.SharedOwnerType) {
		p.SharedOwnerId, p.SharedOwnerUrl = "", ""
	}
	kept := p.Coauthors[:0]
	for _, a := range p.Coauthors {
		if !gdpr.PersonEntity(a.Type) {
			kept = append(kept, a)
		}
	}
	p.Coauthors = kept
}

// Privatize sets the author key, applies pseudonymisation and puts erased
// accounts' replacement IDs in place of theirs (D-098: the comment and its
// text stay). A comment of a page erased before D-098 is redacted; it
// returns false then.
func (e *Emitter) Privatize(c *fbv1.Comment) bool {
	if e.Suppression.PageSuppressed(c.PageId) {
		gdpr.Redact(c)
		return false
	}
	// A comment already stored under a replacement comes with that as its
	// author (Suppression.KeepComments).
	if c.Author != nil && !gdpr.IsReplacement(c.Author.Id) {
		c.Author.AuthorKey = gdpr.AuthorKey(e.HMACKey, c.Author.Id)
	}
	// Erased accounts first: the author's name, link and picture tell an
	// erased person under a new ID.
	e.erased().Comment(c)
	if e.Pseudonymize {
		gdpr.ScrubMentions(c.TextRanges)
		if a := c.Author; a != nil && !gdpr.IsReplacement(a.Id) {
			a.Id, a.Name, a.Url, a.AvatarUrl = "", "", "", ""
		}
	}
	return true
}

// Media publishes discovered media metadata, except of a page erased before
// D-098 and an erased account's profile pictures and banners.
func (e *Emitter) Media(ctx context.Context, b *kafka.Batch, src Source, m *fbv1.Media) error {
	if e.Suppression.PageSuppressed(m.PageId) || !e.erased().Media(m) {
		return nil
	}
	e.stamp(src, "media:"+m.MediaId, m, func(o *fbv1.Observation) { m.Obs = o })
	return b.AddProto(ctx, topics.Media, m.MediaId, m)
}
