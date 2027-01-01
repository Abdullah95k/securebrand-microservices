// Package scheduler runs the leader-only control loops: scheduled
// re-scrapes, job finalisation, stalled-job reaping, partition maintenance,
// retention and GDPR erasure.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/persist"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Finalizer turns jobs whose tasks are all done into terminal job rows and
// fb.job.v1 events, once the persister has written everything produced so
// far (so "completed" means "queryable"). Until then it counts, in the same
// way, what is stored of each post whose comments a running job has read: with
// a backlog a job runs for a day.
type Finalizer struct {
	DB       *pgxpool.Pool
	Jobs     *jobs.Tracker
	Producer *kafka.Producer
	Timeout  time.Duration
	// PersisterGroup defaults to persist.Group.
	PersisterGroup string
	// Adaptive, when set, re-tiers the page and registers post refreshes
	// once a job's data is stored.
	Adaptive *Adaptive
	// Deletions, when enabled, marks known top-level comments deleted when a
	// full read of their post during the job no longer returned them.
	Deletions Deletions
	// Coverage, when set, sends each finished job's collection.coverage.v1
	// record, and the coverage of each post it read (contract.coverage).
	Coverage *contract.Publisher
	// Marks tells which posts still miss part of a reply thread.
	Marks *checkpoint.Store

	pending []finalBatch
	held    map[string]bool // jobs and readings (jobs.ReadPost.Key) in pending
}

type finalBatch struct {
	jobs  []string
	reads []jobs.ReadPost
	ends  kadm.ListedOffsets
	since time.Time
}

// Tick takes ready jobs and finalises those the persister has caught up
// on. A job leaves the finalize set only once it is finalised, so jobs held
// here while the persister catches up are not lost when the leader changes.
func (f *Finalizer) Tick(ctx context.Context) error {
	ids, err := f.Jobs.ReadyToFinalize(ctx, 500)
	if err != nil {
		return err
	}
	// After the jobs: what a finished job read is then among them.
	reads, err := f.Jobs.PostsRead(ctx, 500)
	if err != nil {
		return err
	}
	if f.held == nil {
		f.held = map[string]bool{}
	}
	var fresh []string
	for _, id := range ids {
		if !f.held[id] {
			fresh = append(fresh, id)
		}
	}
	reads = slices.DeleteFunc(reads, func(r jobs.ReadPost) bool { return f.held[r.Key()] })
	if len(fresh) > 0 || len(reads) > 0 {
		ts := make([]string, len(topics.Entity))
		for i, t := range topics.Entity {
			ts[i] = f.Producer.Topic(t)
		}
		ends, err := kafka.EndOffsets(ctx, f.Producer.Client(), ts...)
		if err != nil {
			return err
		}
		for _, id := range fresh {
			f.held[id] = true
		}
		for _, r := range reads {
			f.held[r.Key()] = true
		}
		f.pending = append(f.pending, finalBatch{jobs: fresh, reads: reads, ends: ends, since: time.Now()})
	}
	group := f.PersisterGroup
	if group == "" {
		group = f.Producer.Topic(persist.Group)
	}
	for len(f.pending) > 0 {
		b := f.pending[0]
		caught, err := kafka.GroupCaughtUp(ctx, f.Producer.Client(), group, b.ends)
		if err != nil {
			slog.Warn("finalizer: offset check failed", "err", err)
		}
		timedOut := time.Since(b.since) > f.Timeout
		if !caught && !timedOut {
			break // nor on the later ones
		}
		if timedOut && !caught {
			slog.Warn("finalizer: persister lag; finalising anyway", "jobs", len(b.jobs), "posts_read", len(b.reads))
		}
		f.pending = f.pending[1:]
		// Before the jobs, whose own figures are the final ones.
		for _, r := range b.reads {
			delete(f.held, r.Key())
		}
		if err := f.countRead(ctx, b.reads); err != nil {
			// Still recorded: taken again on the next tick.
			slog.Error("finalizer: read posts not counted", "posts", len(b.reads), "err", err)
		}
		for _, id := range b.jobs {
			delete(f.held, id)
			if err := f.finalize(ctx, id); err != nil {
				// Still in the set: taken again on the next tick.
				slog.Error("finalizer: job failed to finalise", "job", id, "err", err)
				continue
			}
			if err := f.Jobs.Finalized(ctx, id); err != nil {
				slog.Warn("finalizer: could not clear a finalised job", "job", id, "err", err)
			}
		}
	}
	return nil
}

// countRead writes what is stored of posts whose comments a job has read. A
// job that ended meanwhile has written its own figures.
func (f *Finalizer) countRead(ctx context.Context, reads []jobs.ReadPost) error {
	if len(reads) == 0 {
		return nil
	}
	of := make([]uuid.UUID, 0, len(reads))
	for _, r := range reads {
		if id, err := uuid.Parse(r.Job); err == nil {
			of = append(of, id)
		}
	}
	rows, err := f.DB.Query(ctx, `SELECT job_id::text FROM jobs WHERE job_id = ANY($1) AND status IN ('running','cancelling','finalizing')`, of)
	if err != nil {
		return err
	}
	running, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	ids := make([]int64, len(reads))
	for i, r := range reads {
		ids[i] = r.PostID
	}
	times, err := store.PostTimes(ctx, f.DB, ids)
	if err != nil {
		return fmt.Errorf("the posts' times: %w", err)
	}
	for _, r := range reads {
		created, ok := times[r.PostID]
		if !ok || !slices.Contains(running, r.Job) {
			continue
		}
		// One at a time: the persister locks many posts at once.
		rows, err := f.countStored(ctx, []int64{r.PostID}, []time.Time{created}, []string{storedState(r.State)}, true)
		if err != nil {
			return err
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return f.Jobs.ClearPostsRead(ctx, reads)
}

// storedState is posts.comments_state for a post a job left in state.
func storedState(state string) string {
	switch state {
	case jobs.PostPending, jobs.PostFailed:
		return "partial"
	case jobs.PostCapped:
		return jobs.PostComplete
	}
	return state
}

// countStored writes how many comments are stored of the posts, and returns
// them. running: their job goes on, so a read post is complete only once all
// that Facebook counts is stored; its replies may still wait.
func (f *Finalizer) countStored(ctx context.Context, ids []int64, created []time.Time, states []string, running bool) (pgx.Rows, error) {
	return f.DB.Query(ctx, `
		WITH t AS (
			SELECT unnest($1::bigint[]) AS post_id, unnest($2::timestamptz[]) AS created, unnest($3::text[]) AS state
		), counts AS (
			SELECT t.post_id, t.created, t.state,
				(SELECT count(*) FROM comments c WHERE c.post_created_at = t.created AND c.post_id = t.post_id AND c.depth = 0
					AND c.status = 'visible') AS top,
				(SELECT count(*) FROM comments c WHERE c.post_created_at = t.created AND c.post_id = t.post_id AND c.depth > 0
					AND c.status = 'visible') AS replies,
				EXISTS (SELECT 1 FROM posts o WHERE o.post_created_at = t.created AND o.post_id = t.post_id
					AND o.comments_synced_at IS NOT NULL) AS read_before
			FROM t
		)
		UPDATE posts p SET comments_collected = counts.top, replies_collected = counts.replies,
			completeness = CASE WHEN coalesce(p.comment_count_total, 0) = 0 THEN 1
				ELSE least(1.0, (counts.top + counts.replies)::real / p.comment_count_total) END,
			comments_state = CASE WHEN $4 AND counts.state = 'complete' AND counts.top + counts.replies < p.comment_count_total
				THEN 'partial' ELSE counts.state END,
			comments_synced_at = now()
		FROM counts WHERE p.post_created_at = counts.created AND p.post_id = counts.post_id
		RETURNING p.post_id, p.page_id, p.comment_count_total, counts.top, counts.replies, counts.read_before, p.completeness`,
		ids, created, states, running)
}

// Completeness summary stored on the job.
type Completeness struct {
	Posts             int64   `json:"posts"`
	PostsComplete     int64   `json:"posts_complete"`
	PostsTruncated    int64   `json:"posts_truncated"`
	PostsFailed       int64   `json:"posts_failed"`
	MedianRatio       float64 `json:"median_ratio"`
	MinRatio          float64 `json:"min_ratio"`
	CommentsReported  int64   `json:"comments_reported"`
	CommentsCollected int64   `json:"comments_collected"`
	// PostsCapped are the posts among PostsComplete of which part was left
	// out on purpose (jobs.PostCapped).
	PostsCapped int64 `json:"-"`
}

func (f *Finalizer) finalize(ctx context.Context, id string) error {
	jid, err := uuid.Parse(id)
	if err != nil {
		return nil // not ours
	}
	var status, kind, pageRef string
	var lane int16
	var pageID *int64
	var created time.Time
	err = f.DB.QueryRow(ctx, `SELECT status, kind, lane, page_ref, page_id, created_at FROM jobs WHERE job_id = $1`, jid).
		Scan(&status, &kind, &lane, &pageRef, &pageID, &created)
	if err != nil {
		return fmt.Errorf("load job: %w", err)
	}
	if status != "running" && status != "cancelling" && status != "finalizing" {
		return nil // already terminal
	}
	st, err := f.Jobs.Status(ctx, id)
	if err != nil {
		return err
	}
	posts, err := f.Jobs.Posts(ctx, id)
	if err != nil {
		return err
	}
	deleted, err := f.deletions(ctx, id, status == "cancelling")
	if err != nil {
		return fmt.Errorf("deletions: %w", err)
	}
	if deleted > 0 {
		st.Counters["comments_deleted"] += deleted
	}
	comp, stored, err := f.coverage(ctx, posts, topics.LaneName(taskLane(lane)))
	if err != nil {
		return err
	}
	// Before anything that can fail the job and have it finalised again: by
	// then a post it never read no longer looks new (f.postReads).
	f.sendPostCoverage(ctx, id, created, posts, stored)
	final := "completed"
	switch {
	case status == "cancelling":
		final = "cancelled"
	case comp.PostsTruncated > 0 || comp.PostsFailed > 0 || st.Counters["tasks_failed"] > 0 || st.Counters["timelines_truncated"] > 0:
		final = "partial"
	case st.Counters["pages_unavailable"] > 0 && st.Counters["posts"] == 0:
		final = "failed"
	}
	// Re-tier the page and register its posts for refresh before the job
	// turns terminal, so a finished job means an updated schedule.
	if f.Adaptive != nil && pageID != nil && final != "cancelled" {
		if err := f.Adaptive.AfterJob(ctx, *pageID); err != nil {
			slog.Warn("finalizer: adaptive schedule", "job", id, "page", *pageID, "err", err)
		}
	}
	now := time.Now().UTC()
	ev := &fbv1.JobEvent{
		EventId: id + ":" + final, JobId: id, Status: jobStatus(final), Kind: kind, PageRef: pageRef,
		CreatedAt: timestamppb.New(created), FinishedAt: timestamppb.New(now), Counters: st.Counters,
		Completeness: &fbv1.Completeness{Posts: comp.Posts, PostsComplete: comp.PostsComplete, PostsTruncated: comp.PostsTruncated,
			MedianRatio: comp.MedianRatio, MinRatio: comp.MinRatio, CommentsReported: comp.CommentsReported,
			CommentsCollected: comp.CommentsCollected},
	}
	if pageID != nil {
		ev.PageId = *pageID
	}
	// The event goes out before the job turns terminal: a failure after it
	// leaves the job to finalize again, which sends the same event (same
	// id) once more. Turning terminal first would lose it, since a
	// terminal job is never finalized again.
	b := f.Producer.NewBatch()
	if err := b.AddProto(ctx, topics.Job, id, ev); err != nil {
		return err
	}
	if err := b.Wait(ctx); err != nil {
		return err
	}
	sendCoverage(ctx, f.Coverage, f.Jobs, contract.Job{ID: id, Kind: kind, Status: final, PageRef: pageRef, PageID: ev.PageId,
		Created: created, Ended: now, Counters: st.Counters, PostsCapped: comp.PostsCapped, Completeness: comp.contract()})
	cb, _ := json.Marshal(st.Counters)
	compb, _ := json.Marshal(comp)
	// Guarded: a job something else made terminal meanwhile keeps that.
	if _, err := f.DB.Exec(ctx, `UPDATE jobs SET status = $2, counters = $3, completeness = $4, finished_at = $5
		WHERE job_id = $1 AND status IN ('running','cancelling','finalizing')`, jid, final, cb, compb, now); err != nil {
		return err
	}
	// The tier is the one AfterJob just gave the page.
	if _, err := f.DB.Exec(ctx, `UPDATE page_schedule SET page_id = COALESCE(page_id, $2),
		consecutive_failures = CASE WHEN $3 OR ($4 AND tier = $5) THEN consecutive_failures + 1 ELSE 0 END
		WHERE last_job_id = $1`, jid, pageID, final != "completed" && final != "partial", blockedEmpty(st.Counters), DormantTier); err != nil {
		return err
	}
	metrics.Jobs.WithLabelValues(final, topics.LaneName(taskLane(lane))).Inc()
	_ = f.Jobs.Expire(ctx, id, 24*time.Hour)
	slog.Info("job finished", "job", id, "status", final, "posts", st.Counters["posts"], "comments", st.Counters["comments"],
		"replies", st.Counters["replies"], "median_completeness", comp.MedianRatio)
	return nil
}

// contract is the coverage record's completeness. The ratios say something
// only when the job read a post's comments; a post whose read a cap stopped
// counts as cut short.
func (c Completeness) contract() *coveragev1.Completeness {
	out := &coveragev1.Completeness{Posts: c.Posts, PostsComplete: c.PostsComplete - c.PostsCapped,
		PostsTruncated: c.PostsTruncated + c.PostsCapped, CommentsReported: c.CommentsReported, CommentsCollected: c.CommentsCollected}
	if c.Posts > 0 {
		out.MedianRatio, out.MinRatio = &c.MedianRatio, &c.MinRatio
	}
	return out
}

// sendCoverage sends an ended job's coverage record (pub nil: off), with how
// far its timeline scan looked. When that is unknown the record goes out
// without it: nothing then counts as looked through.
func sendCoverage(ctx context.Context, pub *contract.Publisher, tr *jobs.Tracker, j contract.Job) {
	if pub == nil {
		return
	}
	var err error
	if j.From, j.To, err = tr.Window(ctx, j.ID); err != nil {
		slog.Warn("coverage: how far the job looked is unknown", "job", j.ID, "err", err)
	}
	pub.PublishCoverage(ctx, j)
}

// Deletions configures deletion detection.
type Deletions struct {
	Enabled bool
	// CountSlack: how far, as a share of Facebook's comment count, what a
	// full read returned may be from that count and the read still count as
	// complete.
	CountSlack float64
}

// What a deletion check can come to (fbs_deletion_checks_total).
const (
	checkDone    = "checked"
	checkPartial = "skipped_partial"  // the read returned fewer comments than Facebook counts
	checkOver    = "skipped_over"     // it returned more
	checkNoCount = "skipped_no_count" // Facebook gave no count, and none is stored from shortly before
	checkUnsure  = "skipped_unsure"   // a stored count, but what was written since isn't known for certain
)

const (
	// storedCountAge is how old a stored count may be and still stand in for
	// the one a read didn't give.
	storedCountAge = 7 * 24 * time.Hour
	// countLag is how long after a comment is written Facebook's count may
	// not have it yet.
	countLag = 10 * time.Minute
)

// verdict tells whether a full read that returned covered comments and
// replies accounts for the reported ones.
func (d Deletions) verdict(covered, reported int64) string {
	slack := int64(math.Round(d.CountSlack * float64(reported)))
	switch {
	case reported <= 0:
		return checkNoCount
	case covered < reported-slack:
		return checkPartial
	case covered > reported+slack:
		return checkOver
	}
	return checkDone
}

// DeletionsFrom reads the deletion settings from the configuration.
func DeletionsFrom(cfg *config.Config) Deletions {
	pr := cfg.Scheduler.PostRefresh
	return Deletions{Enabled: pr.DetectDeletions, CountSlack: pr.DeletionCountSlack}
}

// deletions compares the stored top-level comments of each post read in full
// during the job with what that read returned. A comment stored before the
// read began and not returned by it is published as deleted on
// fb.comment.v1, with its replies, and marked deleted in the store. It
// returns how many were marked; a cancelled job only drops its pass records.
func (f *Finalizer) deletions(ctx context.Context, job string, cancelled bool) (int64, error) {
	passes, posts, err := f.Jobs.Passes(ctx, job)
	if err != nil || len(posts) == 0 {
		return 0, err
	}
	var marked int64
	if f.Deletions.Enabled && !cancelled {
		var dels []*fbv1.Comment
		for _, p := range passes {
			ds, err := f.missing(ctx, job, p)
			if err != nil {
				return 0, err
			}
			dels = append(dels, ds...)
		}
		if len(dels) > 0 {
			// One time for the whole check: a comment and the replies deleted
			// with it share deleted_at, so a later sighting of the comment
			// restores them together.
			at := time.Now().UTC()
			em := emit.Emitter{Producer: f.Producer, Now: func() time.Time { return at }}
			src := emit.Source{JobID: job, Query: "comments", Mode: fbv1.CrawlMode_CRAWL_MODE_RECRAWL}
			b := f.Producer.NewBatch()
			for _, d := range dels {
				if err := em.CommentDeleted(ctx, b, src, d); err != nil {
					return 0, err
				}
			}
			if err := b.Wait(ctx); err != nil {
				return 0, err
			}
			// The persister may apply the records first; either way they are
			// marked once, all at the same time (a row without an observation
			// would get its own now(), and its replies wouldn't come back with
			// the comment).
			for _, d := range dels {
				d.Obs = &fbv1.Observation{ObservedAt: timestamppb.New(at)}
			}
			if _, err := persist.MarkDeleted(ctx, f.DB, dels); err != nil {
				return 0, err
			}
			marked = int64(len(dels))
			// Before the pass records go: a retry finds these already
			// marked and does not count them again.
			if err := f.Jobs.AddCounters(ctx, job, map[string]int64{"comments_deleted": marked}); err != nil {
				return 0, err
			}
		}
	}
	return marked, f.Jobs.ClearPasses(ctx, job, posts)
}

// missing returns the top-level comments of p's post stored before the pass
// began and not returned by it, with their replies. Only a complete read
// counts: the comments it returned, with the reply counts Facebook gave for
// them, must add up to the post's comment count from the same read, or else
// to the last one stored before it (storedCount), within
// Deletions.CountSlack. Otherwise Facebook may have answered partially and
// the post is skipped; the metrics keep how far off it was, and how many of
// its stored comments the read left out.
func (f *Finalizer) missing(ctx context.Context, job string, p jobs.Pass) ([]*fbv1.Comment, error) {
	seen, err := f.Jobs.Seen(ctx, job, p.PostID)
	if err != nil {
		return nil, err
	}
	var covered int64
	for _, replies := range seen {
		covered += 1 + replies
	}
	times, err := store.PostTimes(ctx, f.DB, []int64{p.PostID})
	if err != nil {
		return nil, err
	}
	if t, ok := times[p.PostID]; ok {
		p.PostCreated = t // not the read's own: its comments are stored under this one
	}
	outcome := ""
	if p.Reported == 0 {
		var since int64
		if p.Reported, since, outcome, err = f.storedCount(ctx, p, seen); err != nil {
			return nil, err
		}
		covered -= since
	}
	if outcome == "" {
		outcome = f.Deletions.verdict(covered, p.Reported)
	}
	rows, err := f.DB.Query(ctx, `SELECT comment_id, page_id FROM comments
		WHERE post_created_at = $1 AND post_id = $2 AND depth = 0 AND status = 'visible' AND NOT redacted
		  AND first_seen_at < $3`, p.PostCreated, p.PostID, p.Start)
	if err != nil {
		return nil, err
	}
	var out []*fbv1.Comment
	stored := 0
	for rows.Next() {
		var id, page int64
		if err := rows.Scan(&id, &page); err != nil {
			rows.Close()
			return nil, err
		}
		stored++
		if _, ok := seen[id]; !ok {
			out = append(out, &fbv1.Comment{CommentId: id, PostId: p.PostID, PageId: page,
				PostCreatedAt: timestamppb.New(p.PostCreated)})
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	metrics.DeletionChecks.WithLabelValues(outcome).Inc()
	if p.Reported > 0 {
		metrics.DeletionCheckRatio.WithLabelValues("all").Observe(float64(covered) / float64(p.Reported))
		metrics.DeletionCheckRatio.WithLabelValues("top").Observe(float64(len(seen)) / float64(p.Reported))
	}
	if stored > 0 {
		metrics.DeletionCheckUnreturned.WithLabelValues(outcome).Observe(float64(len(out)) / float64(stored))
	}
	if outcome != checkDone {
		slog.Debug("finalizer: comment read doesn't add up; not checked for deletions", "job", job, "post", p.PostID,
			"outcome", outcome, "returned", covered, "top", len(seen), "reported", p.Reported, "stored", stored, "unreturned", len(out))
		return nil, nil
	}
	if len(out) == 0 {
		return nil, nil
	}
	// Deleting a comment deletes its replies.
	roots := make([]int64, len(out))
	for i, c := range out {
		roots[i] = c.CommentId
	}
	rows, err = f.DB.Query(ctx, `SELECT comment_id, page_id, depth FROM comments
		WHERE post_created_at = $1 AND post_id = $2 AND root_comment_id = ANY($3) AND depth > 0
		  AND status = 'visible' AND NOT redacted`, p.PostCreated, p.PostID, roots)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, page int64
		var depth int16
		if err := rows.Scan(&id, &page, &depth); err != nil {
			return nil, err
		}
		out = append(out, &fbv1.Comment{CommentId: id, PostId: p.PostID, PageId: page,
			PostCreatedAt: timestamppb.New(p.PostCreated), Depth: int32(depth)})
	}
	return out, rows.Err()
}

// storedCount returns what stands in for the count a read didn't give:
// Facebook's last count of p's post before the read, and how many of the
// comments and replies the read returned (seen) were written since, which that
// count doesn't have. outcome is empty, or why it can't be used.
//
// An unknown new comment would make up for one the read left out, and that one
// would be taken for deleted. So each comment returned must be stored, with
// its time, the post's reply threads read to their end, and none written so
// shortly before the count that it may lack it. What is counted too much only
// makes the read look partial.
func (f *Finalizer) storedCount(ctx context.Context, p jobs.Pass, seen map[int64]int64) (count, since int64, outcome string, err error) {
	var at time.Time
	err = f.DB.QueryRow(ctx, `SELECT comment_count, captured_at FROM post_metrics
		WHERE post_id = $1 AND captured_at >= $2 AND captured_at < $3 AND comment_count IS NOT NULL
		ORDER BY captured_at DESC LIMIT 1`, p.PostID, p.Start.Add(-storedCountAge), p.Start).Scan(&count, &at)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && count <= 0 {
		return 0, 0, checkNoCount, nil
	}
	if err != nil {
		return 0, 0, "", err
	}
	if f.Marks == nil {
		return 0, 0, checkUnsure, nil
	}
	cut, err := f.Marks.IncompleteAmong(ctx, []int64{p.PostID})
	if err != nil {
		return 0, 0, "", err
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	var known, unclear int
	if err := f.DB.QueryRow(ctx, `SELECT count(*) FILTER (WHERE depth = 0 AND comment_id = ANY($3)),
			count(*) FILTER (WHERE created_at > $4 AND (depth = 0 AND comment_id = ANY($3)
				OR depth > 0 AND root_comment_id = ANY($3) AND status = 'visible')),
			count(*) FILTER (WHERE created_at IS NULL OR created_at > $5 AND created_at <= $4)
		FROM comments WHERE post_created_at = $1 AND post_id = $2`,
		p.PostCreated, p.PostID, ids, at, at.Add(-countLag)).Scan(&known, &since, &unclear); err != nil {
		return 0, 0, "", err
	}
	if cut[p.PostID] || known < len(ids) || unclear > 0 {
		return 0, 0, checkUnsure, nil
	}
	return count, since, "", nil
}

// storedPost is what the database holds of one of the job's posts.
type storedPost struct {
	id, page     int64
	reported     *int64 // Facebook's count of its comments
	top, replies int64
	readBefore   bool // an earlier job tried to read its comments
}

// sendPostCoverage sends the coverage of each post the job read
// (contract.coverage), without waiting for it. It never fails the job: a
// post it leaves out sends its own when it is next read.
func (f *Finalizer) sendPostCoverage(ctx context.Context, job string, created time.Time, posts []jobs.PostState, stored []storedPost) {
	if f.Coverage == nil || len(stored) == 0 {
		return
	}
	reads, err := f.postReads(ctx, job, created, posts, stored)
	if err != nil {
		slog.Warn("finalizer: the posts' coverage was not sent", "job", job, "err", err)
		metrics.ContractEvents.WithLabelValues("post_coverage", "failed").Add(float64(len(stored)))
		return
	}
	f.Coverage.PublishPostCoverage(ctx, reads)
}

// postReads tells how the job left each post's comments. A post it has no
// reading of is left out, so the last one stays, unless none was ever tried.
func (f *Finalizer) postReads(ctx context.Context, job string, created time.Time, posts []jobs.PostState, stored []storedPost) ([]contract.PostRead, error) {
	read, err := f.Jobs.Reads(ctx, job)
	if err != nil {
		return nil, fmt.Errorf("the job's readings: %w", err)
	}
	ids := make([]int64, len(stored))
	for i, s := range stored {
		ids[i] = s.id
	}
	missing := map[int64]bool{} // posts with a reply thread that was not read to its end
	if f.Marks != nil {
		if missing, err = f.Marks.IncompleteAmong(ctx, ids); err != nil {
			return nil, fmt.Errorf("the posts' marks: %w", err)
		}
	}
	states := make(map[int64]string, len(posts))
	for _, p := range posts {
		states[p.PostID] = p.State
	}
	var out []contract.PostRead
	for _, s := range stored {
		r := contract.PostRead{PostID: s.id, PageID: s.page, JobID: job, Collected: s.top, Replies: s.replies, Reported: s.reported,
			ParserVersion: parse.CommentsVersion}
		state := states[s.id]
		last, ok := read[s.id]
		switch {
		case ok:
			r.Began = last.Began
			r.State, r.Reason = readState(state, last.Behind, missing[s.id])
		case state != jobs.PostComplete && state != jobs.PostCapped && !s.readBefore && s.top+s.replies == 0:
			r.Began, r.State, r.Reason = created, contentv1.CommentsState_COMMENTS_STATE_NOT_READ, "error"
			if state == jobs.PostTruncated {
				r.Reason = "wall"
			}
		default:
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// readState is the contract's state of a reading, and why it isn't complete.
func readState(state string, behind, missing bool) (contentv1.CommentsState, string) {
	switch {
	case state == jobs.PostTruncated:
		return contentv1.CommentsState_COMMENTS_STATE_TRUNCATED, "wall"
	case state != jobs.PostComplete && state != jobs.PostCapped, missing:
		return contentv1.CommentsState_COMMENTS_STATE_TRUNCATED, "error"
	case state == jobs.PostCapped, behind:
		return contentv1.CommentsState_COMMENTS_STATE_PARTIAL, "limit"
	}
	return contentv1.CommentsState_COMMENTS_STATE_COMPLETE, ""
}

// coverage writes per-post collected counts and completeness, and returns
// the job summary and what is stored of each post.
func (f *Finalizer) coverage(ctx context.Context, posts []jobs.PostState, lane string) (Completeness, []storedPost, error) {
	var c Completeness
	var stored []storedPost
	var ids []int64
	var created []time.Time
	var states []string
	for _, p := range posts {
		switch p.State {
		case jobs.PostComplete, jobs.PostCapped, jobs.PostTruncated, jobs.PostFailed, jobs.PostPending:
			ids = append(ids, p.PostID)
			created = append(created, p.CreatedAt)
			states = append(states, storedState(p.State))
			if p.State == jobs.PostCapped {
				c.PostsCapped++
			}
			switch p.State {
			case jobs.PostComplete, jobs.PostCapped:
				c.PostsComplete++
			case jobs.PostTruncated:
				c.PostsTruncated++
			default:
				c.PostsFailed++
			}
		}
	}
	c.Posts = int64(len(ids))
	if len(ids) == 0 {
		c.MedianRatio, c.MinRatio = 1, 1
		return c, nil, nil
	}
	times, err := store.PostTimes(ctx, f.DB, ids)
	if err != nil {
		return c, nil, fmt.Errorf("coverage: the posts' times: %w", err)
	}
	for i, id := range ids {
		if t, ok := times[id]; ok {
			created[i] = t
		}
	}
	rows, err := f.countStored(ctx, ids, created, states, false)
	if err != nil {
		return c, nil, fmt.Errorf("coverage: %w", err)
	}
	var ratios []float64
	for rows.Next() {
		var s storedPost
		var ratio float32
		if err := rows.Scan(&s.id, &s.page, &s.reported, &s.top, &s.replies, &s.readBefore, &ratio); err != nil {
			rows.Close()
			return c, nil, err
		}
		stored = append(stored, s)
		var reported int64
		if s.reported != nil {
			reported = *s.reported
		}
		c.CommentsReported += reported
		c.CommentsCollected += s.top + s.replies
		ratios = append(ratios, float64(ratio))
		metrics.CommentCompleteness.WithLabelValues(lane).Observe(float64(ratio))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return c, nil, err
	}
	if len(ratios) > 0 {
		sort.Float64s(ratios)
		c.MinRatio = ratios[0]
		c.MedianRatio = ratios[len(ratios)/2]
		c.MedianRatio = math.Round(c.MedianRatio*1000) / 1000
		c.MinRatio = math.Round(c.MinRatio*1000) / 1000
	}
	return c, stored, nil
}

// blockedEmpty says whether a job was blocked (a wall, a rate limit, a
// checkpoint) and brought nothing back. On a dormant page (DormantTier) it
// counts against the page's schedule like a failed job
// (consecutive_failures, which doubles the wait for the next run, up to 30
// days): otherwise a page Facebook walls on every visit would be visited
// every interval forever, each wall dropping an identity and pausing an
// exit's page loads. Pages that post are left alone, so a block storm
// doesn't push back every busy page. One visit that brings anything back,
// or a post that lifts the page out of the dormant tier, resets the count.
func blockedEmpty(counters map[string]int64) bool {
	return counters["blocked"] > 0 && counters["posts"] == 0 && counters["comments"] == 0 && counters["replies"] == 0
}

func jobStatus(s string) fbv1.JobStatus {
	switch s {
	case "completed":
		return fbv1.JobStatus_JOB_STATUS_COMPLETED
	case "partial":
		return fbv1.JobStatus_JOB_STATUS_PARTIAL
	case "cancelled":
		return fbv1.JobStatus_JOB_STATUS_CANCELLED
	case "failed":
		return fbv1.JobStatus_JOB_STATUS_FAILED
	default:
		return fbv1.JobStatus_JOB_STATUS_RUNNING
	}
}
