package contract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// PostRead is how a finished job left a post's comments.
type PostRead struct {
	PostID, PageID int64
	JobID          string
	State          contentv1.CommentsState
	// Reason says why it isn't complete: "limit", "wall" or "error".
	Reason string
	// Began is when the job's last reading of the comments began: it holds
	// every comment made until then that Facebook showed, and maybe later
	// ones. For a post never read it is when its job was created.
	Began time.Time
	// Collected are the top-level comments stored, Replies the replies.
	Collected, Replies int64
	// Reported is Facebook's own count of both; nil when unknown.
	Reported      *int64
	ParserVersion uint32
}

// coverageGate prefixes a post's ID for contract_state: its coverage is
// sent on its own, apart from its content and counts.
const coverageGate = "coverage/"

// PostCoverage maps a reading to a partial content.post.v1 event that
// carries only Post.coverage (unset fields are unchanged), or nil for a post
// it doesn't concern: an erased page's (D-098), and one filed under its
// page's own number, whose ID would name the account.
//
// Each reading of a post with comments is sent, so synced_at says to when an
// answer would have been seen. A post without comments is seen again on
// every check of its page: as with counts, it is sent when something
// changed, and at least once a day.
func PostCoverage(r PostRead, m Meta) *Event {
	if r.PostID <= 0 || r.PageID <= 0 || r.PostID == r.PageID || r.Began.IsZero() {
		return nil
	}
	cov := &contentv1.ItemCoverage{CommentsState: r.State, CommentsReported: r.Reported, RepliesAvailable: proto.Bool(true), Reason: r.Reason}
	if r.State != contentv1.CommentsState_COMMENTS_STATE_NOT_READ {
		cov.CommentsCollected, cov.RepliesCollected = proto.Int64(r.Collected), proto.Int64(r.Replies)
		cov.SyncedAt = exactTime(timestamppb.New(r.Began))
		if r.Reported != nil {
			cov.Completeness = proto.Float64(1)
			if n := *r.Reported; n > 0 {
				cov.Completeness = proto.Float64(min(1, float64(r.Collected+r.Replies)/float64(n)))
			}
		}
	}
	gated := cov
	if r.Reported != nil && *r.Reported == 0 && r.Collected+r.Replies == 0 {
		gated = proto.Clone(cov).(*contentv1.ItemCoverage)
		gated.SyncedAt = nil
	}
	h := hashOf(gated)
	id, native := PostID(r.PostID), strconv.FormatInt(r.PostID, 10)
	o := &fbv1.Observation{ObservedAt: timestamppb.New(r.Began), QueryName: "comments", ParserVersion: r.ParserVersion, JobIds: []string{r.JobID}}
	p := &contentv1.Post{AccountId: m.pageAccount(r.PageID), Coverage: cov, Envelope: envelope(m, "post", id, native, o, h, true)}
	// Its own event ID: the post's content may have been seen at the same
	// instant, and the same reading can end differently in two jobs.
	sum := sha256.Sum256([]byte(coverageGate + id + "|" + strconv.FormatInt(p.Envelope.Version, 10) + "|" + hex.EncodeToString(hashOf(cov))))
	p.Envelope.EventId = hex.EncodeToString(sum[:16])
	return &Event{Topic: TopicPost, Key: id, ID: coverageGate + id, Counts: true, Hash: h, Msg: p}
}

func isCoverage(e Event) bool { return strings.HasPrefix(e.ID, coverageGate) }

// PublishPostCoverage sends the posts' coverage. Like PublishCoverage it
// doesn't hold up the job: it returns at once, and an event that can't be
// delivered is logged and counted; the post's next reading sends its own.
// The returned channel is closed when it is done.
func (p *Publisher) PublishPostCoverage(ctx context.Context, reads []PostRead) <-chan struct{} {
	done := make(chan struct{})
	if len(reads) == 0 {
		close(done)
		return done
	}
	// Goes on when the caller stops meanwhile.
	ctx = context.WithoutCancel(ctx)
	go func() {
		defer close(done)
		pages := make([]int64, 0, 1)
		for _, r := range reads {
			if !slices.Contains(pages, r.PageID) {
				pages = append(pages, r.PageID)
			}
		}
		// A page erased while its job ran: its number is not sent again.
		sup, err := gdpr.Lookup(ctx, p.DB, nil, pages)
		if err != nil {
			slog.Warn("contract: reading erased accounts failed; the posts' coverage is not sent", "posts", len(reads), "err", err)
			metrics.ContractEvents.WithLabelValues("post_coverage", "failed").Add(float64(len(reads)))
			return
		}
		var evs []Event
		for _, r := range reads {
			if sup.PageSuppressed(r.PageID) {
				continue
			}
			if e := PostCoverage(r, p.Meta); e != nil {
				evs = append(evs, *e)
			}
		}
		for chunk := range slices.Chunk(evs, 500) {
			if res := p.PublishEvents(ctx, chunk); res.Failed > 0 {
				return // the topic takes none now
			}
		}
	}()
	return done
}
