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

// Page publishes a page profile.
func (e *Emitter) Page(ctx context.Context, b *kafka.Batch, src Source, p *fbv1.Page) error {
	e.stamp(src, "page:"+strconv.FormatInt(p.PageId, 10), p, func(o *fbv1.Observation) { p.Obs = o })
	return b.AddProto(ctx, topics.Page, strconv.FormatInt(p.PageId, 10), p)
}

// Post publishes a post and an engagement sample. A post of an erased page
// is not published (a task already running when the erasure came).
func (e *Emitter) Post(ctx context.Context, b *kafka.Batch, src Source, p *fbv1.Post) error {
	if e.Suppression.PageSuppressed(p.PageId) {
		return nil
	}
	e.scrubMentions(p.TextRanges)
	e.scrubSharedOwner(p)
	e.scrubCoauthors(p)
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

// Comment applies privacy rules and publishes a comment. It returns false
// when the comment was redacted (its media must not be downloaded). A
// comment of an erased page is not published at all, as its post isn't.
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

// scrubMentions clears person mentions: all of them when pseudonymising,
// else those of erased authors.
func (e *Emitter) scrubMentions(rs []*fbv1.TextRange) {
	if e.Pseudonymize {
		gdpr.ScrubMentions(rs)
		return
	}
	gdpr.ScrubSuppressedMentions(e.Suppression, rs, gdpr.MentionedKeys(e.HMACKey, rs))
}

// scrubSharedOwner clears the owner of a shared post as a person mention
// is cleared: always when pseudonymising, else when erased. A Page's
// stays.
func (e *Emitter) scrubSharedOwner(p *fbv1.Post) {
	if (p.SharedOwnerId == "" && p.SharedOwnerUrl == "") || !gdpr.PersonEntity(p.SharedOwnerType) {
		return
	}
	if e.Pseudonymize || e.Suppression.AuthorSuppressed(gdpr.AuthorKey(e.HMACKey, p.SharedOwnerId)) {
		p.SharedOwnerId, p.SharedOwnerUrl = "", ""
	}
}

// scrubCoauthors drops co-authors who may be people as a person mention
// is cleared: all of them when pseudonymising, else the erased ones.
// Pages stay.
func (e *Emitter) scrubCoauthors(p *fbv1.Post) {
	kept := p.Coauthors[:0]
	for _, a := range p.Coauthors {
		if gdpr.PersonEntity(a.Type) && (e.Pseudonymize || e.Suppression.AuthorSuppressed(gdpr.AuthorKey(e.HMACKey, a.Id))) {
			continue
		}
		kept = append(kept, a)
	}
	p.Coauthors = kept
}

// Privatize sets the author key, applies pseudonymisation and redacts
// comments of suppressed authors and pages. It returns false if the comment
// was redacted.
func (e *Emitter) Privatize(c *fbv1.Comment) bool {
	if e.Suppression.PageSuppressed(c.PageId) {
		gdpr.Redact(c)
		return false
	}
	e.scrubMentions(c.TextRanges)
	if c.Author == nil {
		return true
	}
	c.Author.AuthorKey = gdpr.AuthorKey(e.HMACKey, c.Author.Id)
	if e.Suppression.AuthorSuppressed(c.Author.AuthorKey) {
		gdpr.Redact(c)
		return false
	}
	if e.Pseudonymize {
		c.Author.Id, c.Author.Name, c.Author.Url, c.Author.AvatarUrl = "", "", "", ""
	}
	return true
}

// Media publishes discovered media metadata, except of an erased page.
func (e *Emitter) Media(ctx context.Context, b *kafka.Batch, src Source, m *fbv1.Media) error {
	if e.Suppression.PageSuppressed(m.PageId) {
		return nil
	}
	e.stamp(src, "media:"+m.MediaId, m, func(o *fbv1.Observation) { m.Obs = o })
	return b.AddProto(ctx, topics.Media, m.MediaId, m)
}
