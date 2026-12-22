package contract

import (
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
)

// Synthetic jobs only.
func sampleJob() Job {
	at := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	return Job{ID: "0197-job", Kind: "scheduled", Status: "completed", PageRef: "v:examplepage", PageID: 1001,
		Created: at.Add(-5 * time.Minute), Ended: at, From: at.Add(-80 * time.Hour), To: at.Add(-time.Hour),
		Counters: map[string]int64{"requests": 4, "wire_bytes": 900, "posts": 3, "comments": 5, "replies": 2, "page_loads": 1, "pages_fetched": 2}}
}

func TestCoverageRecord(t *testing.T) {
	j := sampleJob()
	c := Coverage(j, meta)
	if c.Platform != "fb" || c.Collector != meta.Collector || c.JobId != j.ID || c.SubjectId != "fb:account:1001" || c.SubjectRef != "v:examplepage" ||
		c.Kind != coveragev1.JobKind_JOB_KIND_SCHEDULED || c.Status != coveragev1.JobStatus_JOB_STATUS_COMPLETED || c.JobCount != 1 {
		t.Errorf("record: %v", c)
	}
	if !c.CreatedAt.AsTime().Equal(j.Created) || !c.FinishedAt.AsTime().Equal(j.Ended) || !c.WindowFrom.AsTime().Equal(j.From) || !c.WindowTo.AsTime().Equal(j.To) {
		t.Errorf("times: %v", c)
	}
	if p := c.Provenance; p.Collector != meta.Collector || p.CollectorVersion != meta.CollectorVersion || len(p.JobIds) != 1 || p.JobIds[0] != j.ID ||
		p.Acquisition != contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT {
		t.Errorf("provenance: %v", c.Provenance)
	}
	want := map[string]int64{"requests": 4, "bytes": 900, "posts": 3, "comments": 5, "replies": 2, "page_loads": 1, "fb.pages_fetched": 2}
	if len(c.Counters) != len(want) || len(c.Reasons) != 0 {
		t.Errorf("counters %v, reasons %v", c.Counters, c.Reasons)
	}
	for k, v := range want {
		if c.Counters[k] != v {
			t.Errorf("counter %s = %d, want %d", k, c.Counters[k], v)
		}
	}

	// The same end has the same event ID, another end another.
	again := Coverage(j, meta)
	j.Status = "cancelled"
	if other := Coverage(j, meta); c.EventId == "" || again.EventId != c.EventId || other.EventId == c.EventId {
		t.Errorf("event IDs: %q, %q, %q", c.EventId, again.EventId, other.EventId)
	}
	for kind, want := range map[string]coveragev1.JobKind{"backfill": coveragev1.JobKind_JOB_KIND_BACKFILL, "on_demand": coveragev1.JobKind_JOB_KIND_ON_DEMAND} {
		j.Kind = kind
		if got := Coverage(j, meta).Kind; got != want {
			t.Errorf("%s: %s", kind, got)
		}
	}
}

func TestCoverageStatusAndReasons(t *testing.T) {
	for name, c := range map[string]struct {
		status   string
		counters map[string]int64
		capped   int64
		stalled  string
		want     coveragev1.JobStatus
		reasons  map[string]int64
	}{
		"complete":             {"completed", nil, 0, "", coveragev1.JobStatus_JOB_STATUS_COMPLETED, nil},
		"blocked, then read":   {"completed", map[string]int64{"blocked": 2}, 0, "", coveragev1.JobStatus_JOB_STATUS_COMPLETED, map[string]int64{"rate_limited": 2}},
		"comment cap":          {"completed", nil, 4, "", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"limit": 4}},
		"post cap":             {"completed", map[string]int64{"timelines_capped": 1}, 0, "", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"limit": 1}},
		"replies cut short":    {"completed", map[string]int64{"threads_truncated": 3}, 0, "", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"wall": 3}},
		"timeline cut short":   {"partial", map[string]int64{"timelines_truncated": 1}, 0, "", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"wall": 1}},
		"comments cut short":   {"partial", map[string]int64{"posts_truncated": 2}, 0, "", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"wall": 2}},
		"reads given up":       {"partial", map[string]int64{"tasks_failed": 1, "drift": 3}, 0, "", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"failed": 1, "parse_error": 3}},
		"post gone":            {"completed", map[string]int64{"posts_unavailable": 1}, 0, "", coveragev1.JobStatus_JOB_STATUS_COMPLETED, map[string]int64{"removed": 1}},
		"page gone":            {"failed", map[string]int64{"pages_unavailable": 1}, 0, "", coveragev1.JobStatus_JOB_STATUS_FAILED, map[string]int64{"removed": 1}},
		"no timeline":          {"completed", map[string]int64{"pages_no_feed": 1}, 0, "", coveragev1.JobStatus_JOB_STATUS_FAILED, map[string]int64{"removed": 1}},
		"stopped moving":       {"partial", nil, 0, "stalled with pending tasks", coveragev1.JobStatus_JOB_STATUS_PARTIAL, map[string]int64{"stalled": 1}},
		"cancelled":            {"cancelled", map[string]int64{"cancelled": 2}, 0, "", coveragev1.JobStatus_JOB_STATUS_CANCELLED, nil},
		"cancelled at the cap": {"cancelled", nil, 1, "", coveragev1.JobStatus_JOB_STATUS_CANCELLED, map[string]int64{"limit": 1}},
	} {
		j := sampleJob()
		j.Status, j.Counters, j.PostsCapped, j.Stalled = c.status, c.counters, c.capped, c.stalled
		r := Coverage(j, meta)
		got := map[string]int64{}
		for _, x := range r.Reasons {
			got[x.Class] += x.Count
			if x.Detail == "" {
				t.Errorf("%s: %s has no detail", name, x.Class)
			}
		}
		if r.Status != c.want || len(got) != len(c.reasons) {
			t.Errorf("%s: %s %v, want %s %v", name, r.Status, got, c.want, c.reasons)
		}
		for k, n := range c.reasons {
			if got[k] != n {
				t.Errorf("%s: %s = %d, want %d", name, k, got[k], n)
			}
		}
	}
}

// Whose record it is: the page's number, also when only its reference holds
// it; none when it was never resolved; and no record for an erased account.
func TestCoverageSubject(t *testing.T) {
	j := sampleJob()
	j.PageID, j.PageRef = 0, "id:1002"
	if c := Coverage(j, meta); c.SubjectId != "fb:account:1002" {
		t.Errorf("subject from the reference: %q", c.SubjectId)
	}
	j.PageRef, j.From, j.To = "v:nobody", time.Time{}, time.Time{}
	if c := Coverage(j, meta); c.SubjectId != "" || c.SubjectRef != "v:nobody" || c.WindowFrom != nil || c.WindowTo != nil {
		t.Errorf("a page never resolved: %v", c)
	}
	j = sampleJob()
	j.PageID = -77
	if c := Coverage(j, meta); c != nil {
		t.Errorf("an erased account's stand-in number: %v", c)
	}
	j = sampleJob()
	j.Counters["pages_suppressed"] = 1
	if c := Coverage(j, meta); c != nil {
		t.Errorf("an account erased during the job: %v", c)
	}
}
