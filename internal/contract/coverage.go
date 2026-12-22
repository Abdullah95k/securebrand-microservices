package contract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"strconv"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// TopicCoverage carries one record per finished page job, keyed by the job
// ID (registry/topics.yaml). The platform creates it.
const TopicCoverage = "collection.coverage.v1"

// Job is a finished page job, as its coverage record tells it.
type Job struct {
	ID, Kind string
	// Status is the job's own: completed, partial, failed or cancelled.
	Status  string
	PageRef string
	PageID  int64 // 0 when the page was never resolved
	Created time.Time
	Ended   time.Time
	// From and To are the oldest and newest post time the job's timeline
	// scan looked through; zero when it read no post there.
	From, To time.Time
	Counters map[string]int64
	// Completeness is nil when the job was closed without one.
	Completeness *coveragev1.Completeness
	// PostsCapped counts the posts whose comments were read only as far as
	// the job's max_comments_per_post.
	PostsCapped int64
	// Stalled says why a job that stopped moving was closed; else empty.
	Stalled string
}

// sharedCounters maps fbs's counters to the contract's shared names; the
// others are published as "fb.<name>".
var sharedCounters = map[string]string{
	"requests": "requests", "wire_bytes": "bytes", "posts": "posts", "comments": "comments", "replies": "replies",
	"blocked": "blocked", "page_loads": "page_loads",
}

// missedCounters maps the counters of what a job missed to the contract's
// reason classes (coverage.proto, Reason). "failed" and "stalled" are not
// among those it lists; igs sends "stalled" too.
var missedCounters = []struct{ counter, class, detail string }{
	{"timelines_truncated", "wall", "timeline cut short by the login wall"},
	{"posts_truncated", "wall", "posts whose comments were cut short by the login wall"},
	{"threads_truncated", "wall", "reply threads cut short by the login wall"},
	{"timelines_capped", "limit", "timeline stopped at the job's post cap"},
	{"pages_unavailable", "removed", "page not found"},
	{"pages_no_feed", "removed", "page without a timeline"},
	{"posts_unavailable", "removed", "posts not found"},
	{"blocked", "rate_limited", "requests blocked or rate limited"},
	{"drift", "parse_error", "answers that could not be read"},
	{"tasks_failed", "failed", "reads given up after every retry"},
}

// Coverage is a finished job's collection.coverage.v1 record, or nil for a
// page whose account was erased (D-098): its number is not sent again.
func Coverage(j Job, m Meta) *coveragev1.JobCoverage {
	if j.PageID < 0 || j.Counters["pages_suppressed"] > 0 {
		return nil
	}
	sum := sha256.Sum256([]byte("coverage|" + j.ID + "|" + j.Status))
	c := &coveragev1.JobCoverage{EventId: hex.EncodeToString(sum[:]), Platform: Platform, Collector: m.Collector, JobId: j.ID,
		Kind: jobKinds[j.Kind], Status: coverageStatus(j), SubjectRef: j.PageRef,
		CreatedAt: timestamppb.New(j.Created), FinishedAt: timestamppb.New(j.Ended),
		Counters: map[string]int64{}, Completeness: j.Completeness, JobCount: 1,
		Provenance: &contentv1.Provenance{Collector: m.Collector, CollectorVersion: m.CollectorVersion, JobIds: []string{j.ID},
			Acquisition: m.Acquisition}}
	if j.PageID == 0 {
		j.PageID = task.RefID(j.PageRef)
	}
	if j.PageID > 0 {
		c.SubjectId = AccountID(strconv.FormatInt(j.PageID, 10))
	}
	if !j.From.IsZero() {
		c.WindowFrom, c.WindowTo = timestamppb.New(j.From), timestamppb.New(j.To)
	}
	for k, v := range j.Counters {
		if shared, ok := sharedCounters[k]; ok {
			c.Counters[shared] = v
		} else {
			c.Counters["fb."+k] = v
		}
	}
	if j.Stalled != "" {
		c.Reasons = append(c.Reasons, &coveragev1.Reason{Class: "stalled", Count: 1, Detail: j.Stalled})
	}
	if j.PostsCapped > 0 {
		c.Reasons = append(c.Reasons, &coveragev1.Reason{Class: "limit", Count: j.PostsCapped,
			Detail: "posts whose comments were read only as far as the job's comment cap"})
	}
	for _, r := range missedCounters {
		if n := j.Counters[r.counter]; n > 0 {
			c.Reasons = append(c.Reasons, &coveragev1.Reason{Class: r.class, Count: n, Detail: r.detail})
		}
	}
	return c
}

var jobKinds = map[string]coveragev1.JobKind{
	dispatch.KindScheduled: coveragev1.JobKind_JOB_KIND_SCHEDULED,
	dispatch.KindBackfill:  coveragev1.JobKind_JOB_KIND_BACKFILL,
	dispatch.KindOnDemand:  coveragev1.JobKind_JOB_KIND_ON_DEMAND,
}

// coverageStatus is the job's status, except where fbs calls a job complete
// that didn't read everything: a read stopped by one of the job's caps or a
// reply thread cut short makes it partial, and a page without a timeline,
// where nothing was looked at, failed.
func coverageStatus(j Job) coveragev1.JobStatus {
	switch j.Status {
	case "completed":
		switch {
		case j.Counters["pages_no_feed"] > 0 && j.Counters["posts"] == 0:
			return coveragev1.JobStatus_JOB_STATUS_FAILED
		case j.PostsCapped > 0 || j.Counters["timelines_capped"] > 0 || j.Counters["threads_truncated"] > 0:
			return coveragev1.JobStatus_JOB_STATUS_PARTIAL
		}
		return coveragev1.JobStatus_JOB_STATUS_COMPLETED
	case "partial":
		return coveragev1.JobStatus_JOB_STATUS_PARTIAL
	case "failed":
		return coveragev1.JobStatus_JOB_STATUS_FAILED
	case "cancelled":
		return coveragev1.JobStatus_JOB_STATUS_CANCELLED
	}
	return coveragev1.JobStatus_JOB_STATUS_UNSPECIFIED
}

// PublishCoverage sends a finished job's record. It doesn't wait for the
// delivery: a job must end, and its page's next one start, whether or not
// the topic takes the record. One that can't be delivered is logged and
// counted, and the page's next job sends its own.
func (p *Publisher) PublishCoverage(ctx context.Context, j Job) {
	c := Coverage(j, p.Meta)
	if c == nil {
		return
	}
	v, err := proto.Marshal(c)
	if err != nil {
		slog.Warn("contract: a job's coverage record can't be encoded; not sent", "job", j.ID, "err", err)
		metrics.ContractEvents.WithLabelValues("coverage", "invalid").Inc()
		return
	}
	rec := &kgo.Record{Topic: p.Producer.Topic(TopicCoverage), Key: []byte(j.ID), Value: v, Headers: []kgo.RecordHeader{
		{Key: HeaderType, Value: []byte(proto.MessageName(c))},
		{Key: HeaderContract, Value: []byte(contracts.Version)},
		{Key: kafka.HeaderContentType, Value: []byte(kafka.ContentTypeProto)},
	}}
	// Kept when the caller stops meanwhile: closing the producer flushes it.
	p.Producer.Client().Produce(context.WithoutCancel(ctx), rec, func(_ *kgo.Record, err error) {
		outcome := "published"
		if err != nil {
			outcome = "failed"
			slog.Warn("contract: a job's coverage record was not delivered", "job", j.ID, "err", err)
		}
		metrics.ContractEvents.WithLabelValues("coverage", outcome).Inc()
	})
}
