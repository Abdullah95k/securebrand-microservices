package contract_test

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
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
	if _, err := db.Exec(ctx, `INSERT INTO contract_state (id, content_hash) VALUES ($1, '\x01')`, candidate); err != nil {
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
	if err := r.Tombstone(ctx, 1001, []string{"id:1001", "v:examplepage"}); err != nil {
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
	if err := db.QueryRow(ctx, `SELECT count(*) FROM contract_state WHERE id = 'fb:account:1001' OR id = $1`, candidate).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d rows about the account kept (%v)", left, err)
	}
}
