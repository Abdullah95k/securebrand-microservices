package contract_test

import (
	"context"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/persist"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// records reads every record on the contract topics under prefix, as sent
// (tombstones included), keyed by topic.
func records(t *testing.T, brokers []string, prod *kafka.Producer, prefix string) map[string][]*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	names := make([]string, len(contract.Topics))
	for i, tp := range contract.Topics {
		names[i] = prefix + tp
	}
	ends, err := kadm.NewClient(prod.Client()).ListEndOffsets(ctx, names...)
	if err != nil {
		t.Fatal(err)
	}
	var want, got int64
	ends.Each(func(o kadm.ListedOffset) { want += max(o.Offset, 0) })
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(names...), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	out := map[string][]*kgo.Record{}
	for got < want {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d records", got, want)
		}
		fs.EachRecord(func(r *kgo.Record) {
			got++
			tp := strings.TrimPrefix(r.Topic, prefix)
			out[tp] = append(out[tp], r)
		})
	}
	return out
}

// last decodes the last record about id (its envelope's) on a topic,
// checking it passes the contract's checks, and counts them.
func last[M interface {
	proto.Message
	GetEnvelope() *contentv1.Envelope
}](t *testing.T, rs []*kgo.Record, id string, newM func() M) (M, int) {
	t.Helper()
	var found M
	n := 0
	for _, r := range rs {
		if r.Value == nil {
			continue
		}
		m := newM()
		if err := proto.Unmarshal(r.Value, m); err != nil {
			t.Fatal(err)
		}
		if m.GetEnvelope().GetId() == id {
			n, found = n+1, m
		}
	}
	if n == 0 {
		t.Fatalf("nothing sent about %s", id)
	}
	if err := contract.Check(contract.Event{Msg: found}, true); err != nil {
		t.Fatalf("%s refused by the contract's checks: %v", id, err)
	}
	return found, n
}

// D-098: after the eraser rewrote what it keeps, the republisher sends the
// posts and comments again under the replacement IDs, with a higher
// version; sent again, nothing goes out. The account's tombstone goes on
// the account topics, and what was sent about it is forgotten.
func TestErasuresRepublishAndTombstone(t *testing.T) {
	db := testenv.Postgres(t)
	brokers := testenv.Kafka(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	live := seed(t, db, now)
	prefix := testenv.TopicPrefix()
	prod := newProducer(t, brokers, prefix)
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true}
	if r := pub.Publish(ctx, live); r.Failed > 0 || r.Published == 0 {
		t.Fatalf("live: %+v", r)
	}
	candidate := "candidate:" + contract.CandidateKey("fb", "ExamplePage") + "|ig:account:1"
	if _, err := db.Exec(ctx, `INSERT INTO contract_state (id, content_hash) VALUES ($1, '\x01'), ('coverage/fb:post:1001', '\x01')`, candidate); err != nil {
		t.Fatal(err)
	}

	// The eraser's work: page 1001 and the author of comment 501 erased.
	key := []byte("secret")
	page, author := gdpr.NewReplacement(), gdpr.NewReplacement()
	syn := gdpr.SyntheticID(page)
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('author', $1, $2, $3), ('author', '01', $4, $5)`,
			[]any{hex.EncodeToString(gdpr.AccountKey(key, 1001)), page, syn, author, gdpr.SyntheticID(author)}},
		{`UPDATE posts SET page_id = $1, permalink = 'https://www.facebook.com/' || post_id, extra = NULL,
			author_id = $2, author_name = NULL, author_url = NULL WHERE page_id = 1001`, []any{syn, page}},
		{`UPDATE post_index SET page_id = $1 WHERE page_id = 1001`, []any{syn}},
		{`UPDATE comments SET page_id = $1 WHERE page_id = 1001`, []any{syn}},
		{`DELETE FROM pages WHERE page_id = 1001`, nil},
	} {
		if _, err := db.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatalf("%s: %v", q.sql, err)
		}
	}
	var ch gdpr.Changed
	if err := db.QueryRow(ctx, `SELECT array_agg(post_created_at), array_agg(post_id) FROM posts WHERE page_id = $1`, syn).
		Scan(&ch.PostCreated, &ch.PostIDs); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT array_agg(post_created_at), array_agg(post_id), array_agg(comment_id) FROM comments WHERE page_id = $1`, syn).
		Scan(&ch.CommentPostCreated, &ch.CommentPosts, &ch.CommentIDs); err != nil {
		t.Fatal(err)
	}
	if len(ch.PostIDs) != 3 || len(ch.CommentIDs) != 3 {
		t.Fatalf("changed %+v", ch)
	}
	// A pass lists some twice.
	ch.PostCreated, ch.PostIDs = append(ch.PostCreated, ch.PostCreated[0]), append(ch.PostIDs, ch.PostIDs[0])

	r := &contract.Erasures{Pub: pub, HMACKey: key, Batch: 2}
	if n, err := r.Republish(ctx, &ch, time.Now()); err != nil || n < len(ch.PostIDs)-1+len(ch.CommentIDs) {
		t.Fatalf("republish: %d %v", n, err)
	}
	if n, err := r.Republish(ctx, &ch, time.Now()); err != nil || n != 0 {
		t.Fatalf("republished again: %d %v", n, err)
	}
	if err := r.Tombstone(ctx, []int64{1001}, []string{"id:1001", "v:examplepage"}); err != nil {
		t.Fatal(err)
	}

	got := records(t, brokers, prod, prefix)
	newPost, newComment := func() *contentv1.Post { return &contentv1.Post{} }, func() *contentv1.Comment { return &contentv1.Comment{} }
	p, n := last(t, got[contract.TopicPost], "fb:post:11", newPost)
	if n != 2 || p.AccountId != page || p.Author.GetId() != page || p.Author.GetDisplayName() != "" || p.Text.GetText() != "Hello #news" {
		t.Errorf("post 11 (%d sent): account %q author %+v text %q", n, p.AccountId, p.Author, p.Text.GetText())
	}
	first := newPost()
	for _, r := range got[contract.TopicPost] {
		if proto.Unmarshal(r.Value, first) == nil && first.Envelope.GetId() == "fb:post:11" {
			break
		}
	}
	if p.Envelope.Version <= first.Envelope.Version {
		t.Errorf("version %d is not above %d", p.Envelope.Version, first.Envelope.Version)
	}
	c, n := last(t, got[contract.TopicComment], "fb:comment:501", newComment)
	if n != 2 || c.AccountId != page || c.Author.GetAccount().GetId() != author || c.Author.GetAccount().GetDisplayName() != "" ||
		c.Text.GetText() != "Nice" {
		t.Errorf("comment 501 (%d sent): account %q author %+v text %q", n, c.AccountId, c.Author, c.Text.GetText())
	}
	if c, _ := last(t, got[contract.TopicComment], "fb:comment:502", newComment); c.AccountId != page ||
		c.Author.GetAccount().GetDisplayName() != "B. Person" {
		t.Errorf("comment 502: account %q author %+v", c.AccountId, c.Author)
	}
	for _, tp := range []string{contract.TopicAccount, contract.TopicAccountSnapshot} {
		rs := got[tp]
		if len(rs) == 0 || string(rs[len(rs)-1].Key) != "fb:account:1001" || rs[len(rs)-1].Value != nil {
			t.Errorf("%s: no tombstone for the account last", tp)
		}
	}
	var left int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM contract_state WHERE id LIKE '%:1001' OR id = $1`, candidate).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d rows about the account kept (%v)", left, err)
	}
}

// shareOf31 is another page's share (33) of page n's post 31, as read.
func shareOf31(o *fbv1.Observation, created *timestamppb.Timestamp, n int64) *fbv1.Post {
	native := strconv.FormatInt(n, 10)
	link := "https://www.facebook.com/permalink.php?story_fbid=31&id=" + native
	return &fbv1.Post{Obs: o, PostId: 33, PageId: 1002, CreatedAt: created, Text: "worth reading", SharedPostId: n64(31), SharedPostUrl: link,
		SharedOwnerId: native, SharedOwnerUrl: "https://www.facebook.com/" + native, SharedOwnerType: "Page",
		FacebookLinks: []string{link}, Status: fbv1.PostStatus_POST_STATUS_VISIBLE}
}

// accountAsPost stores what fbs held in November: page n with a real post
// (31) and a "post" filed under the page's own number, with two comments
// that have counts, beside another page's posts that share them (32 the
// account, 33 the real post). It returns what the persister of then sent.
func accountAsPost(t *testing.T, db *pgxpool.Pool, now time.Time, n int64) contract.Batch {
	t.Helper()
	ctx := context.Background()
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	var live contract.Batch
	w := &persist.Writer{DB: db, Collect: &live}
	created, seen := timestamppb.New(now.Add(-time.Hour)), now.Add(-time.Minute)
	const stored = 99 // the writer refuses the account's number now: stored as 99, then renamed
	native := strconv.FormatInt(n, 10)
	link := "https://www.facebook.com/" + native
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: ob(seen, "pg"), PageId: n, Name: "Example Page", Kind: "page", Status: fbv1.PageStatus_PAGE_STATUS_ACTIVE}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Posts(ctx, []*fbv1.Post{
		{Obs: ob(seen, "p1"), PostId: stored, PageId: n, CreatedAt: created, Text: "the account", Permalink: link, CommentCount: n64(2),
			Status: fbv1.PostStatus_POST_STATUS_VISIBLE},
		{Obs: ob(seen, "p2"), PostId: 31, PageId: n, CreatedAt: created, Text: "a real post", CommentCount: n64(0), Status: fbv1.PostStatus_POST_STATUS_VISIBLE},
		{Obs: ob(seen, "p3"), PostId: 32, PageId: 1002, CreatedAt: created, Text: "a share", SharedPostId: n64(n), SharedPostUrl: link,
			Status: fbv1.PostStatus_POST_STATUS_VISIBLE},
		shareOf31(ob(seen, "p4"), created, n),
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{
		{Obs: ob(seen, "c1"), CommentId: 701, PostId: stored, PageId: n, PostCreatedAt: created, CreatedAt: created, Text: "Nice", Url: link + "?comment_id=701",
			Author: &fbv1.Author{Id: "100000000000001", Name: "A. Person", AuthorKey: []byte{1}}, Reactions: &fbv1.Reactions{Total: 4}, ReplyCount: n64(1)},
		{Obs: ob(seen, "c2"), CommentId: 702, PostId: stored, PageId: n, PostCreatedAt: created, CreatedAt: created, Text: "Yes", Depth: 1,
			ParentCommentId: n64(701), RootCommentId: n64(701), Author: &fbv1.Author{Id: "100000000000002", Name: "B. Person", AuthorKey: []byte{2}},
			Reactions: &fbv1.Reactions{Total: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"posts", "post_index", "post_metrics", "comments"} {
		if _, err := db.Exec(ctx, `UPDATE `+table+` SET post_id = $1 WHERE post_id = $2`, n, stored); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range live.Posts {
		if p.PostId == stored {
			p.PostId = n
		}
	}
	for _, c := range live.Comments {
		c.PostId = n
	}
	return live
}

// An account filed as a post, sent before fbs refused it: erasing the
// account leaves its number nowhere in what consumers hold. The post is
// withdrawn from the topics keyed by post, its comments go out again (with
// their counts) under fb:post:erased:<...>, and the share of it points at
// nothing. The share of its real post keeps that post's ID and says nothing
// else of the account, also once it is read again. The eraser and the
// publisher run together, as in the scheduler.
func TestErasureWithdrawsAnAccountFiledAsAPost(t *testing.T) {
	db := testenv.Postgres(t)
	brokers := testenv.Kafka(t)
	ctx := context.Background()
	const account = int64(100064000000777)
	const number = "100064000000777"
	live := accountAsPost(t, db, time.Now().UTC().Truncate(time.Second), account)
	prefix := testenv.TopicPrefix()
	prod := newProducer(t, brokers, prefix)
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true}
	if r := pub.Publish(ctx, live); r.Failed+r.Invalid > 0 || r.Published == 0 {
		t.Fatalf("live: %+v", r)
	}
	if _, err := db.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, page_id, input, status) VALUES (gen_random_uuid(), 'page', $1, '{}', 'pending')`, account); err != nil {
		t.Fatal(err)
	}
	key := []byte("secret")
	e := &gdpr.Eraser{DB: db, Producer: prod, HMACKey: key, Mode: gdpr.ModeApply, Republisher: &contract.Erasures{Pub: pub, HMACKey: key}}
	for range 2 {
		if err := e.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `UPDATE erasure_requests SET next_attempt_at = now() - interval '1 second'`); err != nil {
			t.Fatal(err)
		}
	}
	var status, rep string
	if err := db.QueryRow(ctx, `SELECT status, replacement_id FROM erasure_requests`).Scan(&status, &rep); err != nil || status != "done" {
		t.Fatalf("request %q: %v", status, err)
	}
	newPost := func() *contentv1.Post { return &contentv1.Post{} }
	share := func(when string, sent int, owner string) {
		t.Helper()
		p, n := last(t, records(t, brokers, prod, prefix)[contract.TopicPost], "fb:post:33", newPost)
		if r := p.Reshare; n != sent || r.GetPostId() != "fb:post:31" || r.GetPostUrl() != "" || r.GetOwner().GetId() != owner ||
			r.GetOwner().GetUrl() != "" || len(p.Links) != 0 || p.Text.GetText() != "worth reading" {
			t.Errorf("share, %s (%d sent): %+v links %v text %q", when, n, r, p.Links, p.Text.GetText())
		}
	}
	share("erased", 2, "")
	var again contract.Batch
	w := &persist.Writer{DB: db, Collect: &again, HMACKey: key}
	now := time.Now().UTC().Truncate(time.Second)
	if err := w.Posts(ctx, []*fbv1.Post{shareOf31(ob(now.Add(time.Minute), "p5"), live.Posts[0].CreatedAt, account)}); err != nil {
		t.Fatal(err)
	}
	if r := pub.Publish(ctx, again); r.Failed+r.Invalid > 0 || r.Published == 0 {
		t.Fatalf("read again: %+v", r)
	}
	share("read again", 3, rep)
	var links int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM posts WHERE post_id IN (32, 33) AND shared_post_url IS NOT NULL`).Scan(&links); err != nil || links != 0 {
		t.Errorf("%d shares stored with a link (%v)", links, err)
	}

	got := records(t, brokers, prod, prefix)
	for _, tp := range []string{contract.TopicPost, contract.TopicMetrics, contract.TopicComment} {
		withdrawn, before := false, 0
		for _, r := range got[tp] {
			if string(r.Key) != "fb:post:"+number {
				continue
			}
			if withdrawn = r.Value == nil; !withdrawn {
				before++
			}
		}
		if !withdrawn || before == 0 {
			t.Errorf("%s: %d records under the account's number, withdrawn last: %v", tp, before, withdrawn)
		}
	}
	// What a consumer holds: per item, its latest version, without what a
	// tombstone withdrew. (Records of one key keep their order.)
	for tp, rs := range got {
		latest := map[string]*kgo.Record{}
		version := map[string]int64{}
		for _, r := range rs {
			if r.Value == nil {
				for id, h := range latest {
					if string(h.Key) == string(r.Key) {
						delete(latest, id)
					}
				}
				continue
			}
			// Every message has its envelope first; a Post reads any of them.
			var m contentv1.Post
			if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(r.Value[:envelopeLen(t, r.Value)], &m); err != nil {
				t.Fatal(err)
			}
			if id := m.Envelope.GetId(); m.Envelope.GetVersion() >= version[id] {
				latest[id], version[id] = r, m.Envelope.GetVersion()
			}
		}
		for id, r := range latest {
			if strings.Contains(string(r.Key), number) || strings.Contains(string(r.Value), number) {
				t.Errorf("%s: %s still holds the account's number", tp, id)
			}
		}
	}
	post := "fb:post:" + strings.TrimPrefix(rep, "fb:account:")
	c, _ := last(t, got[contract.TopicComment], "fb:comment:701", func() *contentv1.Comment { return &contentv1.Comment{} })
	if c.PostId != post || c.AccountId != rep || c.Text.GetText() != "Nice" || c.Url != "" || c.Author.GetAccount().GetDisplayName() != "A. Person" {
		t.Errorf("comment 701: post %q account %q url %q text %q", c.PostId, c.AccountId, c.Url, c.Text.GetText())
	}
	if c, _ := last(t, got[contract.TopicComment], "fb:comment:702", func() *contentv1.Comment { return &contentv1.Comment{} }); c.PostId != post || c.ParentCommentId != "fb:comment:701" {
		t.Errorf("reply 702: post %q parent %q", c.PostId, c.ParentCommentId)
	}
	m, n := last(t, got[contract.TopicMetrics], "fb:comment:701", func() *contentv1.Metrics { return &contentv1.Metrics{} })
	if m.ParentId != post || n != 2 {
		t.Errorf("comment 701's counts: parent %q, sent %d times", m.ParentId, n)
	}
	if p, _ := last(t, got[contract.TopicPost], "fb:post:32", func() *contentv1.Post { return &contentv1.Post{} }); p.Reshare != nil {
		t.Errorf("the share still points somewhere: %v", p.Reshare)
	}
	if p, _ := last(t, got[contract.TopicPost], "fb:post:31", func() *contentv1.Post { return &contentv1.Post{} }); p.AccountId != rep || p.Text.GetText() != "a real post" {
		t.Errorf("post 31: account %q text %q", p.AccountId, p.Text.GetText())
	}
	var left int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM contract_state WHERE id LIKE '%' || $1 || '%'`, number).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d contract_state rows name the account (%v)", left, err)
	}
}

// envelopeLen is the length of a message's first field, its envelope.
func envelopeLen(t *testing.T, b []byte) int {
	t.Helper()
	num, _, n := protowire.ConsumeField(b)
	if num != 1 || n < 0 {
		t.Fatalf("first field %d (%d)", num, n)
	}
	return n
}

// The backfill leaves out an account filed as a post, with its counts and
// the comments on it, and sends the rest: before its erasure from any
// database, and after it from the pilot's, which no erasure rewrote.
func TestBackfillLeavesOutAccountsFiledAsPosts(t *testing.T) {
	db := testenv.Postgres(t)
	brokers := testenv.Kafka(t)
	ctx := context.Background()
	const account = int64(100064000000777)
	accountAsPost(t, db, time.Now().UTC().Truncate(time.Second), account)
	key := []byte("secret")
	for i, erased := range []bool{false, true} {
		if erased {
			rep := gdpr.NewReplacement()
			if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('author', $1, $2, $3)`,
				hex.EncodeToString(gdpr.AccountKey(key, account)), rep, gdpr.SyntheticID(rep)); err != nil {
				t.Fatal(err)
			}
		}
		prefix := testenv.TopicPrefix()
		prod := newProducer(t, brokers, prefix)
		b := &contract.Backfill{Source: db, State: db, Pub: &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true},
			Meta: backfillMeta, Name: fmt.Sprint("run", i), Other: true, HMACKey: key, Rate: 1e6}
		rep, err := b.Run(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for stage, want := range map[string]int64{"posts": 1, "post_metrics": 1, "comments": 2} {
			if c := rep.Counts[stage]; c.Skipped != want || c.Invalid+c.Failed != 0 {
				t.Errorf("erased %v, %s: %+v, want %d skipped", erased, stage, *c, want)
			}
		}
		sent := map[string]bool{}
		for _, rs := range records(t, brokers, prod, prefix) {
			for _, r := range rs {
				sent[string(r.Key)] = true
			}
		}
		if sent[contract.PostID(account)] || !sent["fb:post:31"] || !sent["fb:post:32"] {
			t.Errorf("erased %v: sent %v", erased, sent)
		}
	}
}

// A post sent under its page's number is read again and filed under its
// real ID: what fbs stored moves with it, its comments go out again (with
// their counts) under the real ID, and the old one is withdrawn. A second
// read changes nothing, and nothing is left for an erasure to find.
func TestRefiledPostWithdrawsItsOldID(t *testing.T) {
	db := testenv.Postgres(t)
	brokers := testenv.Kafka(t)
	ctx := context.Background()
	const account, post = int64(100064000000777), int64(5550000000000101)
	const number = "100064000000777"
	now := time.Now().UTC().Truncate(time.Second)
	live := accountAsPost(t, db, now, account)
	if _, err := db.Exec(ctx, `INSERT INTO media (media_id, fb_media_id, variant, kind, owner_type, owner_id, post_id, page_id, status)
		VALUES ('00000000-0000-0000-0000-0000000000c1', 'f1', 'orig', 'photo', 'post', $1, $1, $1, 'discovered')`, account); err != nil {
		t.Fatal(err)
	}
	prefix := testenv.TopicPrefix()
	prod := newProducer(t, brokers, prefix)
	pub := &contract.Publisher{DB: db, Producer: prod, Meta: backfillMeta, Production: true}
	if r := pub.Publish(ctx, live); r.Failed+r.Invalid > 0 {
		t.Fatalf("live: %+v", r)
	}
	var first time.Time
	if err := db.QueryRow(ctx, `UPDATE posts SET first_seen_at = first_seen_at - interval '40 days' WHERE post_id = $1 RETURNING first_seen_at`, account).Scan(&first); err != nil {
		t.Fatal(err)
	}

	read := func(at time.Time) contract.Batch {
		t.Helper()
		var b contract.Batch
		w := &persist.Writer{DB: db, Collect: &b}
		if err := w.Posts(ctx, []*fbv1.Post{{Obs: ob(at, "again"), PostId: post, PageId: account, CreatedAt: timestamppb.New(now.Add(-time.Hour)),
			Text: "the account", CommentCount: n64(2), Status: fbv1.PostStatus_POST_STATUS_VISIBLE, RefiledFromPage: true}}); err != nil {
			t.Fatal(err)
		}
		if r := pub.Publish(ctx, b); r.Failed+r.Invalid > 0 {
			t.Fatalf("read again: %+v", r)
		}
		return b
	}
	b := read(now)
	if len(b.Refiled) != 1 || !b.Refiled[0].Moved || len(b.Refiled[0].Comments) != 2 {
		t.Fatalf("refiled: %+v", b.Refiled)
	}
	var old, comments, counts, media int
	var seen time.Time
	if err := db.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM posts WHERE post_id = $1) + (SELECT count(*) FROM post_index WHERE post_id = $1) + (SELECT count(*) FROM post_metrics WHERE post_id = $1)
			+ (SELECT count(*) FROM comments WHERE post_id = $1) + (SELECT count(*) FROM media WHERE post_id = $1 OR owner_id = $1)
			+ (SELECT count(*) FROM contract_state WHERE id = 'fb:post:' || $1::bigint),
		(SELECT count(*) FROM comments WHERE post_id = $2), (SELECT count(*) FROM post_metrics WHERE post_id = $2),
		(SELECT count(*) FROM media WHERE post_id = $2 AND owner_id = $2), (SELECT first_seen_at FROM posts WHERE post_id = $2)`, account, post).
		Scan(&old, &comments, &counts, &media, &seen); err != nil {
		t.Fatal(err)
	}
	if old != 0 || comments != 2 || counts != 2 || media != 1 || !seen.Equal(first) {
		t.Errorf("%d rows left under the page's number; moved %d comments, %d counts, %d media, first seen %v (was %v)", old, comments, counts, media, seen, first)
	}
	if b := read(now.Add(time.Minute)); len(b.Refiled) != 1 || b.Refiled[0].Moved || len(b.Refiled[0].Comments) != 0 {
		t.Errorf("read a third time: %+v", b.Refiled)
	}

	got := records(t, brokers, prod, prefix)
	for tp, want := range map[string]int{contract.TopicPost: 2, contract.TopicMetrics: 2, contract.TopicComment: 1} {
		withdrawn, last := 0, false
		for _, r := range got[tp] {
			if string(r.Key) == "fb:post:"+number {
				if last = r.Value == nil; last {
					withdrawn++
				}
			}
		}
		if !last || withdrawn != want {
			t.Errorf("%s: old ID withdrawn %d times (want %d), last record a tombstone: %v", tp, withdrawn, want, last)
		}
	}
	const real = "fb:post:5550000000000101"
	if p, _ := last(t, got[contract.TopicPost], real, func() *contentv1.Post { return &contentv1.Post{} }); p.Text.GetText() != "the account" {
		t.Errorf("the post under its real ID: %q", p.Text.GetText())
	}
	for _, id := range []string{"fb:comment:701", "fb:comment:702"} {
		if c, n := last(t, got[contract.TopicComment], id, func() *contentv1.Comment { return &contentv1.Comment{} }); c.PostId != real || n != 2 {
			t.Errorf("%s: post %q, sent %d times", id, c.PostId, n)
		}
		if m, n := last(t, got[contract.TopicMetrics], id, func() *contentv1.Metrics { return &contentv1.Metrics{} }); m.ParentId != real || n != 2 {
			t.Errorf("%s counts: parent %q, sent %d times", id, m.ParentId, n)
		}
	}
}
