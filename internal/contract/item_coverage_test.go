package contract

import (
	"bytes"
	"context"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/twmb/franz-go/pkg/kadm"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func sampleRead() PostRead {
	return PostRead{PostID: 2001, PageID: 1001, JobID: "0197-job", State: contentv1.CommentsState_COMMENTS_STATE_COMPLETE,
		Began: time.Date(2026, 12, 25, 9, 0, 0, 123456000, time.UTC), Collected: 6, Replies: 2, Reported: i64(10), ParserVersion: 1}
}

// A reading goes out as a partial post that carries only its coverage.
func TestPostCoverageMapsToContract(t *testing.T) {
	r := sampleRead()
	r.State, r.Reason = contentv1.CommentsState_COMMENTS_STATE_PARTIAL, "limit"
	e := PostCoverage(r, meta)
	if e == nil || e.Topic != TopicPost || e.Key != "fb:post:2001" {
		t.Fatalf("event: %+v", e)
	}
	if err := Check(*e, true); err != nil {
		t.Fatalf("refused by the contract's checks: %v", err)
	}
	p := e.Msg.(*contentv1.Post)
	env := p.Envelope
	if env.Id != "fb:post:2001" || !env.Partial || p.AccountId != "fb:account:1001" || !env.ObservedAt.AsTime().Equal(r.Began) ||
		env.Version != r.Began.UnixMicro() || len(env.Provenance.JobIds) != 1 || env.Provenance.JobIds[0] != r.JobID {
		t.Errorf("envelope: %v", env)
	}
	c := p.Coverage
	if c.CommentsState != r.State || c.Reason != "limit" || c.GetCommentsCollected() != 6 || c.GetRepliesCollected() != 2 || c.GetCommentsReported() != 10 ||
		c.GetCompleteness() != 0.8 || !c.GetRepliesAvailable() || !c.SyncedAt.GetAt().AsTime().Equal(r.Began) ||
		c.SyncedAt.Precision != contentv1.TimePrecision_TIME_PRECISION_EXACT {
		t.Errorf("coverage: %v", c)
	}
	// Nothing else is said of the post.
	rest := proto.Clone(p).(*contentv1.Post)
	rest.Envelope, rest.Coverage, rest.AccountId = nil, nil, ""
	if proto.Size(rest) != 0 {
		t.Errorf("more than the coverage: %v", rest)
	}

	// Facebook counts deleted and hidden comments, and lags: never above 1.
	r.Reported = i64(5)
	if c := PostCoverage(r, meta).Msg.(*contentv1.Post).Coverage; c.GetCompleteness() != 1 {
		t.Errorf("completeness %v", c.GetCompleteness())
	}
	r.Reported = nil
	if c := PostCoverage(r, meta).Msg.(*contentv1.Post).Coverage; c.CommentsReported != nil || c.Completeness != nil {
		t.Errorf("an unknown count: %v", c)
	}

	// A post never read has no time and no numbers of ours.
	r = sampleRead()
	r.State, r.Reason, r.Collected, r.Replies = contentv1.CommentsState_COMMENTS_STATE_NOT_READ, "wall", 0, 0
	e = PostCoverage(r, meta)
	if err := Check(*e, true); err != nil {
		t.Fatalf("refused by the contract's checks: %v", err)
	}
	if c := e.Msg.(*contentv1.Post).Coverage; c.SyncedAt != nil || c.CommentsCollected != nil || c.RepliesCollected != nil || c.Completeness != nil ||
		c.GetCommentsReported() != 10 || c.Reason != "wall" {
		t.Errorf("not read: %v", c)
	}
}

func TestPostCoverageLeavesOut(t *testing.T) {
	for name, change := range map[string]func(*PostRead){
		"an erased page's":           func(r *PostRead) { r.PageID = -7 },
		"one of no known page":       func(r *PostRead) { r.PageID = 0 },
		"the page's own number":      func(r *PostRead) { r.PostID = r.PageID },
		"an erased one's stand-in":   func(r *PostRead) { r.PostID = -7 },
		"a reading without its time": func(r *PostRead) { r.Began = time.Time{} },
	} {
		r := sampleRead()
		change(&r)
		if e := PostCoverage(r, meta); e != nil {
			t.Errorf("%s: %v", name, e.Msg)
		}
	}
}

// Every reading of a post with comments counts as new; a post without any,
// seen again on each check of its page, only when something changed.
func TestPostCoverageHash(t *testing.T) {
	hash := func(change func(*PostRead)) []byte {
		r := sampleRead()
		change(&r)
		return PostCoverage(r, meta).Hash
	}
	same := func(*PostRead) {}
	later := func(r *PostRead) { r.Began = r.Began.Add(time.Hour) }
	empty := func(r *PostRead) { r.Collected, r.Replies, r.Reported = 0, 0, i64(0) }
	if !bytes.Equal(hash(same), hash(same)) || bytes.Equal(hash(same), hash(later)) {
		t.Error("a post with comments: want the same hash for the same reading only")
	}
	if !bytes.Equal(hash(empty), hash(func(r *PostRead) { empty(r); later(r) })) {
		t.Error("a post without comments: another hash for a later look")
	}
	if bytes.Equal(hash(empty), hash(func(r *PostRead) { empty(r); r.Reported = i64(3) })) {
		t.Error("comments Facebook counts, none collected: the hash of a post without comments")
	}

	// Two ends of one reading are two events, and neither is the post's own.
	r := sampleRead()
	a, again := PostCoverage(r, meta), PostCoverage(r, meta)
	r.State = contentv1.CommentsState_COMMENTS_STATE_TRUNCATED
	b := PostCoverage(r, meta)
	id := func(e *Event) string { return e.Msg.(*contentv1.Post).Envelope.EventId }
	own := envelope(meta, "post", "fb:post:2001", "2001", nil, a.Hash, true).EventId
	if id(a) == "" || id(a) != id(again) || id(a) == id(b) || id(a) == own {
		t.Errorf("event IDs: %q, %q, %q, the post's %q", id(a), id(again), id(b), own)
	}
}

// Sent once per reading, never for a page erased meanwhile, and without
// touching what is recorded of the post's own content and counts.
func TestPublishPostCoverage(t *testing.T) {
	db := testenv.Postgres(t)
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	adm := kadm.NewClient(prod.Client())
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_, _ = adm.DeleteTopics(cctx, prefix+TopicPost)
	}()
	clock := seen
	pub := &Publisher{DB: db, Producer: prod, Meta: meta, Production: true, now: func() time.Time { return clock }}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO contract_state (id, content_hash, counts_hash) VALUES ('fb:post:2001', '\x01', '\x02')`)
	exec(`INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('page', '1002', $1, $2)`,
		gdpr.NewReplacement(), -99)
	sent := func() (n int64) {
		t.Helper()
		ends, err := adm.ListEndOffsets(ctx, prefix+TopicPost)
		if err != nil {
			t.Fatal(err)
		}
		ends.Each(func(o kadm.ListedOffset) { n += max(o.Offset, 0) })
		return n
	}
	read := func(post, page int64, at time.Time, reported int64) PostRead {
		r := sampleRead()
		r.PostID, r.PageID, r.Began, r.Reported = post, page, at, &reported
		if reported == 0 {
			r.Collected, r.Replies = 0, 0
		}
		return r
	}
	at := seen
	for _, step := range []struct {
		name  string
		after time.Duration
		reads []PostRead
		want  int64
	}{
		{"nothing read", 0, nil, 0},
		{"two posts, and one of an erased page", 0, []PostRead{read(2001, 1001, at, 10), read(2002, 1001, at, 0), read(2003, 1002, at, 10)}, 2},
		{"the job finalised again", 0, []PostRead{read(2001, 1001, at, 10), read(2002, 1001, at, 0)}, 2},
		{"an hour later", time.Hour, []PostRead{read(2001, 1001, at.Add(time.Hour), 10), read(2002, 1001, at.Add(time.Hour), 0)}, 3},
		{"a day later", 24 * time.Hour, []PostRead{read(2002, 1001, at.Add(25*time.Hour), 0)}, 4},
	} {
		clock = clock.Add(step.after)
		select {
		case <-pub.PublishPostCoverage(ctx, step.reads):
		case <-ctx.Done():
			t.Fatal("not done in time")
		}
		if step.reads == nil {
			continue // no topic yet
		}
		if n := sent(); n != step.want {
			t.Errorf("%s: %d events in all, want %d", step.name, n, step.want)
		}
	}
	var content, counts []byte
	if err := db.QueryRow(ctx, `SELECT content_hash, counts_hash FROM contract_state WHERE id = 'fb:post:2001'`).Scan(&content, &counts); err != nil ||
		!bytes.Equal(content, []byte{1}) || !bytes.Equal(counts, []byte{2}) {
		t.Errorf("the post's own rows: %x %x %v", content, counts, err)
	}
}
