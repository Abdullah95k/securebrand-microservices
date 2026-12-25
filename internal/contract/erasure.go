package contract

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
)

// Erasures sends what an erasure changed to the unified contract
// (gdpr.Republisher, D-098): the kept posts and comments again, under the
// erased account's replacement ID and with a version above every earlier
// one, and a tombstone for the account on the account topics (and for a
// post filed under its number, on the post's).
type Erasures struct {
	Pub     *Publisher
	HMACKey []byte
	// Batch is how many posts or comments are read at a time (500 when 0).
	Batch int
}

var _ gdpr.Republisher = (*Erasures)(nil)

// Republish reads the changed items as stored now, applies the suppression
// list to them (as the persister does) and sends what differs from what was
// sent. It returns how many events went out; an event that couldn't be
// delivered is an error, so the erasure pass is retried.
func (r *Erasures) Republish(ctx context.Context, ch *gdpr.Changed, at time.Time) (int, error) {
	db := r.Pub.DB
	s, err := readSchema(ctx, db)
	if err != nil {
		return 0, err
	}
	sup := gdpr.NewSuppression(db)
	if err := sup.Load(ctx); err != nil {
		return 0, err
	}
	er := gdpr.Erased{S: sup, Key: r.HMACKey, Pages: true}
	m := r.Pub.Meta
	m.Erased, m.Version = sup, at.UnixMicro()
	n := r.Batch
	if n <= 0 {
		n = 500
	}
	sent := 0
	send := func(evs []Event) error {
		res := r.Pub.PublishEvents(ctx, evs)
		sent += res.Published
		if res.Failed > 0 {
			return fmt.Errorf("contract: %d of %d events not delivered", res.Failed, len(evs))
		}
		return nil
	}
	pc, pids := dedupePosts(ch.PostCreated, ch.PostIDs)
	for i := 0; i < len(pids); i += n {
		j := min(i+n, len(pids))
		ps, err := postsByKey(ctx, db, s, pc[i:j], pids[i:j])
		if err != nil {
			return sent, err
		}
		var evs []Event
		for _, p := range ps {
			if sup.PageSuppressed(p.PageId) {
				continue
			}
			er.Post(p)
			evs = append(evs, Post(p, m)...)
		}
		if err := send(evs); err != nil {
			return sent, err
		}
	}
	cc, cp, cids := dedupeComments(ch.CommentPostCreated, ch.CommentPosts, ch.CommentIDs)
	for i := 0; i < len(cids); i += n {
		j := min(i+n, len(cids))
		cs, err := commentsByKey(ctx, db, s, cc[i:j], cp[i:j], cids[i:j])
		if err != nil {
			return sent, err
		}
		var evs []Event
		for _, c := range cs {
			if sup.PageSuppressed(c.PageId) {
				continue
			}
			er.Comment(c)
			evs = append(evs, Comment(c, m)...)
		}
		if err := send(evs); err != nil {
			return sent, err
		}
	}
	return sent, nil
}

func dedupePosts(created []time.Time, ids []int64) ([]time.Time, []int64) {
	seen := make(map[int64]bool, len(ids))
	var c []time.Time
	var out []int64
	for i, id := range ids {
		if !seen[id] {
			seen[id] = true
			c, out = append(c, created[i]), append(out, id)
		}
	}
	return c, out
}

func dedupeComments(created []time.Time, posts, ids []int64) ([]time.Time, []int64, []int64) {
	seen := make(map[int64]bool, len(ids))
	var c []time.Time
	var p, out []int64
	for i, id := range ids {
		if !seen[id] {
			seen[id] = true
			c, p, out = append(c, created[i]), append(p, posts[i]), append(out, id)
		}
	}
	return c, p, out
}

// Tombstone withdraws the account from the account topics (a record with
// no value under its key) and forgets what was sent about it: its rows in
// contract_state, and those of the candidates it was proposed as (under
// its id or a handle it is known by).
//
// It also withdraws fb:post:<the account's number> from the topics keyed by
// post: the post, its counts, and the comments and their counts filed under
// it (those fbs holds were just sent again under another post ID). An
// account's number is never a post's, so this is safe for every account,
// and it is sent for every one: a retried pass no longer finds the row the
// first try deleted, and consumers may hold one fbs's database doesn't (the
// pilot's).
func (r *Erasures) Tombstone(ctx context.Context, accounts []int64, refs []string) error {
	var ids, prefixes []string
	for _, ref := range refs {
		var native string
		switch {
		case strings.HasPrefix(ref, "id:"):
			native = strings.TrimPrefix(ref, "id:")
			if fbref.ID(native) == "" {
				// A commenter's code: never a candidate or an account of its
				// own, and one person may have thousands.
				continue
			}
		case strings.HasPrefix(ref, "v:"):
			native = strings.TrimPrefix(ref, "v:")
		default:
			continue
		}
		if p := "candidate:" + CandidateKey(Platform, native) + "|"; !slices.Contains(prefixes, p) {
			prefixes = append(prefixes, p)
		}
	}
	var recs []*kgo.Record
	for _, n := range accounts {
		id, post := AccountID(strconv.FormatInt(n, 10)), PostID(n)
		recs = append(recs, r.Pub.tombstones(id, TopicAccount, TopicAccountSnapshot)...)
		recs = append(recs, r.Pub.tombstones(post, TopicPost, TopicMetrics, TopicComment)...)
		ids = append(ids, id, post, coverageGate+post)
	}
	if len(recs) > 0 {
		if err := r.Pub.Producer.ProduceSync(ctx, recs...); err != nil {
			return err
		}
	}
	if len(ids) == 0 && len(prefixes) == 0 {
		return nil
	}
	_, err := r.Pub.DB.Exec(ctx, `DELETE FROM contract_state WHERE id = ANY($1)
		OR EXISTS (SELECT 1 FROM unnest($2::text[]) p WHERE starts_with(contract_state.id, p))`, ids, prefixes)
	return err
}
