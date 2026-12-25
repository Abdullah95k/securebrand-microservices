package scheduler

import (
	"context"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// A finished job tells how it left each post's comments: how far it read,
// why not further, and when the reading began.
func TestFinishedJobsSendPostCoverage(t *testing.T) {
	db := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_, _ = kadm.NewClient(prod.Client()).DeleteTopics(cctx, prefix+contract.TopicCoverage, prefix+contract.TopicPost, prefix+topics.Job)
	}()
	tr, marks := jobs.New(rdb), checkpoint.New(rdb)
	f := &Finalizer{DB: db, Jobs: tr, Producer: prod, Marks: marks, Coverage: &contract.Publisher{DB: db, Producer: prod, Production: true,
		Meta: contract.Meta{Collector: "fbs", CollectorVersion: "test", Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT}}}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err = store.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1})
	must(err)
	created := time.Now().Add(-3 * time.Hour).UTC().Truncate(time.Second)
	began := created.Add(20 * time.Minute)
	posted := time.Now().Add(-50 * time.Hour).UTC().Truncate(time.Second)
	jid := uuid.Must(uuid.NewV7())
	job := jid.String()
	_, err = db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, page_ref, page_id, params, status, created_at)
		VALUES ($1, 'scheduled', 2, 'incremental', 'v:coverage', 4004, '{}', 'running', $2)`, jid, created)
	must(err)

	const (
		complete, partial = contentv1.CommentsState_COMMENTS_STATE_COMPLETE, contentv1.CommentsState_COMMENTS_STATE_PARTIAL
		truncated         = contentv1.CommentsState_COMMENTS_STATE_TRUNCATED
		unread            = contentv1.CommentsState_COMMENTS_STATE_NOT_READ
		none              = contentv1.CommentsState_COMMENTS_STATE_UNSPECIFIED // nothing sent
	)
	posts := []struct {
		name                 string
		state                string
		read, behind, marked bool
		before               bool // read by an earlier job
		comments             int  // stored
		want                 contentv1.CommentsState
		reason               string
	}{
		{name: "read whole", state: jobs.PostComplete, read: true, comments: 2, want: complete},
		{name: "at the job's cap", state: jobs.PostCapped, read: true, comments: 2, want: partial, reason: "limit"},
		{name: "stopped by the wall", state: jobs.PostTruncated, read: true, comments: 1, want: truncated, reason: "wall"},
		{name: "failed on the way", state: jobs.PostFailed, read: true, comments: 1, want: truncated, reason: "error"},
		{name: "left on the way", state: jobs.PostPending, read: true, comments: 1, want: truncated, reason: "error"},
		{name: "a hot page's, replies still to find", state: jobs.PostComplete, read: true, behind: true, comments: 2, want: partial, reason: "limit"},
		{name: "a reply thread missing", state: jobs.PostComplete, read: true, marked: true, comments: 2, want: truncated, reason: "error"},
		{name: "unchanged", state: jobs.PostSkipped, before: true, comments: 2, want: none},
		{name: "gone when read", state: jobs.PostComplete, want: none},
		{name: "failed, read before", state: jobs.PostFailed, before: true, comments: 2, want: none},
		{name: "failed, tried before", state: jobs.PostFailed, before: true, want: none},
		{name: "never read, the wall at once", state: jobs.PostTruncated, want: unread, reason: "wall"},
		{name: "never read, failed", state: jobs.PostFailed, want: unread, reason: "error"},
	}
	for i, p := range posts {
		id := int64(9001 + i)
		var synced *time.Time
		if p.before {
			synced = &posted
		}
		_, err := db.Exec(ctx, `INSERT INTO posts (post_id, post_created_at, page_id, post_type, comment_count_total, comments_synced_at, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, 4004, 'status', 4, $3, '\x01', now(), now())`, id, posted, synced)
		must(err)
		for n := range p.comments {
			_, err := db.Exec(ctx, `INSERT INTO comments (comment_id, post_id, post_created_at, page_id, depth, content_hash, first_seen_at, last_seen_at)
				VALUES ($1, $2, $3, 4004, $4, '\x01', now(), now())`, id*10+int64(n), id, posted, n)
			must(err)
		}
		_, err = tr.SetPost(ctx, job, id, posted.Unix(), 4, p.state)
		must(err)
		if p.read {
			must(tr.ReadBegan(ctx, job, began, id))
		}
		if p.behind {
			must(tr.ReadBehind(ctx, job, id))
		}
		if p.marked {
			must(marks.MarkIncomplete(ctx, id))
		}
	}
	must(f.finalize(ctx, job))

	want := 0
	for _, p := range posts {
		if p.want != none {
			want++
		}
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(prefix+contract.TopicPost), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	must(err)
	defer cl.Close()
	got := map[string]*contentv1.Post{}
	poll := func(ctx context.Context) {
		cl.PollFetches(ctx).EachRecord(func(rec *kgo.Record) {
			p := &contentv1.Post{}
			must(proto.Unmarshal(rec.Value, p))
			if got[string(rec.Key)] != nil {
				t.Errorf("%s sent twice", rec.Key)
			}
			got[string(rec.Key)] = p
		})
	}
	for len(got) < want && ctx.Err() == nil {
		poll(ctx)
	}

	// Finalised again (it stopped before the job turned terminal): the same
	// readings, so nothing more.
	_, err = db.Exec(ctx, `UPDATE jobs SET status = 'running' WHERE job_id = $1`, jid)
	must(err)
	must(f.finalize(ctx, job))
	short, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	for short.Err() == nil {
		poll(short)
	}

	for i, p := range posts {
		e := got[contract.PostID(int64(9001+i))]
		if p.want == none {
			if e != nil {
				t.Errorf("%s: sent %v", p.name, e.Coverage)
			}
			continue
		}
		c := e.GetCoverage()
		if c.GetCommentsState() != p.want || c.GetReason() != p.reason || c.GetCommentsReported() != 4 || !e.GetEnvelope().GetPartial() ||
			e.GetAccountId() != "fb:account:4004" {
			t.Errorf("%s: %v, want %s %q", p.name, e, p.want, p.reason)
			continue
		}
		if p.want == unread {
			if c.SyncedAt != nil || c.CommentsCollected != nil || !e.Envelope.ObservedAt.AsTime().Equal(created) {
				t.Errorf("%s: %v", p.name, e)
			}
			continue
		}
		if !c.SyncedAt.GetAt().AsTime().Equal(began) || !e.Envelope.ObservedAt.AsTime().Equal(began) ||
			c.GetCommentsCollected() != 1 || c.GetRepliesCollected() != int64(p.comments-1) || c.GetCompleteness() != float64(p.comments)/4 {
			t.Errorf("%s: %v", p.name, e)
		}
	}
}
