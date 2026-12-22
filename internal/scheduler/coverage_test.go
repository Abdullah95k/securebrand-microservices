package scheduler

import (
	"context"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Every job that ends sends one coverage record, whether the finalizer or
// the reaper ends it; a topic that takes none doesn't keep a job open.
func TestJobsSendCoverageRecords(t *testing.T) {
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
		_, _ = kadm.NewClient(prod.Client()).DeleteTopics(cctx, prefix+contract.TopicCoverage, prefix+topics.Job)
	}()
	missing, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix + "missing.", NoAutoTopicCreation: true},
		kgo.RecordDeliveryTimeout(20*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Client().Close() // without waiting for what it can't deliver

	tr := jobs.New(rdb)
	job := func(status string) string {
		t.Helper()
		id := uuid.Must(uuid.NewV7())
		if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, page_ref, page_id, params, status, created_at)
			VALUES ($1, 'scheduled', 2, 'incremental', 'v:coverage', 4004, '{}', $2, now() - interval '3 hours')`, id, status); err != nil {
			t.Fatal(err)
		}
		return id.String()
	}
	status := func(id string) (s string) {
		_ = db.QueryRow(ctx, `SELECT status FROM jobs WHERE job_id = $1`, id).Scan(&s)
		return s
	}
	pub := func(p *kafka.Producer) *contract.Publisher {
		return &contract.Publisher{DB: db, Producer: p, Meta: contract.Meta{Collector: "fbs", CollectorVersion: "test",
			Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT}}
	}

	// Without the topic the job ends all the same, and at once.
	f := &Finalizer{DB: db, Jobs: tr, Producer: prod, Coverage: pub(missing)}
	lost := job("running")
	start := time.Now()
	if err := f.finalize(ctx, lost); err != nil || status(lost) != "completed" {
		t.Fatalf("no topic: %v, status %s", err, status(lost))
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("the job waited %s for its record", d)
	}

	// With it off nothing is sent.
	f.Coverage = nil
	off := job("running")
	if err := f.finalize(ctx, off); err != nil {
		t.Fatal(err)
	}

	f.Coverage = pub(prod)
	seen := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	done, stopped, capped := job("running"), job("cancelling"), job("running")
	if err := tr.Looked(ctx, done, []time.Time{seen, seen.Add(-time.Hour)}, nil, true); err != nil {
		t.Fatal(err)
	}
	for post, state := range map[int64]string{1: jobs.PostCapped, 2: jobs.PostComplete} {
		if _, err := tr.SetPost(ctx, capped, post, seen.Unix(), 40, state); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{done, stopped, capped} {
		if err := f.finalize(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	// The job itself stays complete at the cap, as before.
	if s := status(capped); s != "completed" {
		t.Errorf("a job at its comment cap: %s", s)
	}

	// Two that stopped moving: one with tasks lost, one without its state.
	stuck, gone := job("running"), job("running")
	if err := tr.Spawn(ctx, stuck, "root", "child"); err != nil {
		t.Fatal(err)
	}
	if err := tr.Looked(ctx, stuck, []time.Time{seen}, nil, false); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, "{job:"+stuck+"}:last", time.Now().Add(-2*time.Hour).Unix(), 0).Err(); err != nil {
		t.Fatal(err)
	}
	r := &Reaper{DB: db, Jobs: tr, Producer: prod, After: 30 * time.Minute, Coverage: pub(prod)}
	if err := r.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(prefix+contract.TopicCoverage), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	got := map[string]*coveragev1.JobCoverage{}
	read := func(want int) {
		for len(got) < want && ctx.Err() == nil {
			cl.PollFetches(ctx).EachRecord(func(rec *kgo.Record) {
				c := &coveragev1.JobCoverage{}
				if err := proto.Unmarshal(rec.Value, c); err != nil {
					t.Fatal(err)
				}
				if string(rec.Key) != c.JobId || kafka.HeaderValue(rec, contract.HeaderType) != "securebrand.coverage.v1.JobCoverage" ||
					kafka.HeaderValue(rec, contract.HeaderContract) == "" {
					t.Errorf("key %q, headers %v", rec.Key, rec.Headers)
				}
				if got[c.JobId] != nil {
					t.Errorf("two records of one job")
				}
				got[c.JobId] = c
			})
		}
	}
	read(5)
	if len(got) != 5 || got[lost] != nil || got[off] != nil {
		t.Fatalf("%d records: %v", len(got), got)
	}
	for name, w := range map[string]struct {
		id     string
		status coveragev1.JobStatus
		reason string
		window bool
	}{
		"complete":               {done, coveragev1.JobStatus_JOB_STATUS_COMPLETED, "", true},
		"cancelled":              {stopped, coveragev1.JobStatus_JOB_STATUS_CANCELLED, "", false},
		"at its comment cap":     {capped, coveragev1.JobStatus_JOB_STATUS_PARTIAL, "limit", false},
		"stopped moving":         {stuck, coveragev1.JobStatus_JOB_STATUS_PARTIAL, "stalled", true},
		"its accounting is gone": {gone, coveragev1.JobStatus_JOB_STATUS_FAILED, "stalled", false},
	} {
		c := got[w.id]
		var reason string
		if len(c.Reasons) > 0 {
			reason = c.Reasons[0].Class
		}
		if c.Status != w.status || reason != w.reason || (c.WindowFrom != nil) != w.window || c.SubjectId != "fb:account:4004" || c.FinishedAt == nil {
			t.Errorf("%s: %v", name, c)
		}
	}
	if c := got[done]; !c.WindowFrom.AsTime().Equal(seen.Add(-time.Hour)) || !c.WindowTo.AsTime().Equal(seen) {
		t.Errorf("window %s to %s", c.WindowFrom.AsTime(), c.WindowTo.AsTime())
	}
	if m := got[capped].Completeness; m.Posts != 2 || m.PostsComplete != 1 || m.PostsTruncated != 1 {
		t.Errorf("completeness at the cap: %v", m)
	}
	if m := got[done].Completeness; m.Posts != 0 || m.MedianRatio != nil || m.MinRatio != nil {
		t.Errorf("completeness of a job that read no comments: %v", m)
	}
}
