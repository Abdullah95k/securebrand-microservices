// Package dispatch creates jobs: it records the job row, registers the root
// task with job accounting and produces it. The API (on-demand jobs) and the
// scheduler (scheduled re-scrapes, backfills) both use it.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Job kinds.
const (
	KindOnDemand  = "on_demand"
	KindScheduled = "scheduled"
	KindBackfill  = "backfill"
)

// Request describes a job to create.
type Request struct {
	ClientID       *uuid.UUID
	Kind           string
	Lane           taskv1.Lane
	Mode           string // auto | full | incremental
	PageRef        string // normalised
	Limits         *taskv1.Limits
	IdempotencyKey string
	Params         map[string]any
	// Posts are extra root tasks: comment refreshes of older posts that ride
	// on the page's job.
	Posts []PostRoot
	// Hot marks the job's tasks as a check of a hot page. It isn't stored
	// with the job: the API shows jobs, and which pages are hot is
	// confidential (D-088).
	Hot bool
	// Counts are older posts whose counts are read once more, in a scan of
	// their own that rides on the job. Like Hot, not stored with it.
	Counts Counts
	// MaxRunningInLane caps jobs running in Lane fleet-wide (0 = no cap).
	MaxRunningInLane int
}

// Counts names posts of the job's page and the oldest one's time.
type Counts struct {
	Posts []int64
	From  time.Time
}

// PostRoot is a post task to start with a job.
type PostRoot struct {
	Mode  fbv1.CrawlMode
	Scope *taskv1.PostScope
}

// Job is a job row.
type Job struct {
	ID           uuid.UUID        `json:"job_id"`
	Kind         string           `json:"kind"`
	Lane         string           `json:"lane"`
	Mode         string           `json:"mode"`
	PageRef      string           `json:"page_ref"`
	PageID       *int64           `json:"page_id,omitempty"`
	Status       string           `json:"status"`
	Params       json.RawMessage  `json:"params,omitempty"`
	Counters     map[string]int64 `json:"counters,omitempty"`
	Completeness json.RawMessage  `json:"completeness,omitempty"`
	Error        json.RawMessage  `json:"error,omitempty"`
	CreatedAt    time.Time        `json:"created_at"`
	FinishedAt   *time.Time       `json:"finished_at,omitempty"`
	Pending      *int64           `json:"pending_tasks,omitempty"`
}

// Dispatcher creates jobs.
type Dispatcher struct {
	DB       *pgxpool.Pool
	Jobs     *jobs.Tracker
	Producer *kafka.Producer
	BaseURL  string
	// NewPosts is crawler.new_posts: which tasks wait before the rest of the
	// scheduled lane.
	NewPosts config.NewPosts
	// JoinQueued is crawler.join_queued_posts: a scheduled job's refresh of a
	// post whose comments already wait to be read is left to that task.
	JoinQueued bool
	// OneReading is crawler.one_reading_per_post: such a refresh is left to
	// the reading of the post's comments that is under way.
	OneReading bool
}

// ErrTooManyJobs is returned when a client exceeds its concurrent job cap.
var ErrTooManyJobs = errors.New("dispatch: too many running jobs")

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// profileSeen returns when an active page's profile was last stored, or
// nil (unknown, or the page is unavailable and must be looked at again).
func (d *Dispatcher) profileSeen(ctx context.Context, pageID int64) *timestamppb.Timestamp {
	var at *time.Time
	if err := d.DB.QueryRow(ctx, `SELECT last_scraped_at FROM pages WHERE page_id = $1 AND status = 'active'`, pageID).Scan(&at); err != nil || at == nil {
		return nil
	}
	return timestamppb.New(*at)
}

// ErrLaneFull is returned when the lane's fleet-wide job cap is reached.
var ErrLaneFull = errors.New("dispatch: the fleet is running its maximum of jobs in this lane")

// ResolvePageID returns the page id for a normalised ref if known.
func (d *Dispatcher) ResolvePageID(ctx context.Context, ref string) (int64, bool) {
	if strings.HasPrefix(ref, "id:") {
		id := task.RefID(ref)
		return id, id != 0
	}
	var id int64
	err := d.DB.QueryRow(ctx, `SELECT page_id FROM pages WHERE lower(vanity) = $1`, strings.TrimPrefix(ref, "v:")).Scan(&id)
	if err != nil {
		err = d.DB.QueryRow(ctx, `SELECT page_id FROM page_schedule WHERE page_ref = $1 AND page_id IS NOT NULL`, ref).Scan(&id)
	}
	return id, err == nil
}

// Create records and dispatches a job. With an idempotency key it returns
// the existing job instead of creating a duplicate (created = false).
func (d *Dispatcher) Create(ctx context.Context, r Request, maxRunning int) (*Job, bool, error) {
	if r.IdempotencyKey != "" && r.ClientID != nil {
		if j, err := d.byIdempotency(ctx, *r.ClientID, r.IdempotencyKey); err == nil {
			return j, false, nil
		}
	}
	clientCap := maxRunning > 0 && r.ClientID != nil
	pageID, known := d.ResolvePageID(ctx, r.PageRef)
	mode := r.Mode
	if mode == "" || mode == "auto" {
		mode = "full"
		if known {
			var exists bool
			_ = d.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM crawl_cursors WHERE scope_type = 'page_timeline' AND scope_id = $1)`,
				pageID).Scan(&exists)
			if exists {
				mode = "incremental"
			}
		}
	}
	cm := fbv1.CrawlMode_CRAWL_MODE_FULL
	if mode == "incremental" {
		cm = fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, false, err
	}
	params := r.Params
	if params == nil {
		params = map[string]any{}
	}
	params["limits"] = r.Limits
	pb, _ := json.Marshal(params)
	var pid *int64
	if known {
		pid = &pageID
	}
	var idem *string
	if r.IdempotencyKey != "" {
		idem = &r.IdempotencyKey
	}
	j := &Job{ID: id, Kind: r.Kind, Lane: topics.LaneName(r.Lane), Mode: mode, PageRef: r.PageRef, PageID: pid,
		Status: "running", Params: pb, CreatedAt: time.Now().UTC()}
	insert := func(db execer) error {
		_, err := db.Exec(ctx, `INSERT INTO jobs (job_id, api_client_id, kind, lane, mode, page_ref, page_id, params, status,
			idempotency_key, created_at, dispatched_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'running',$9,$10,$10)`,
			id, r.ClientID, r.Kind, int16(r.Lane), mode, r.PageRef, pid, pb, idem, j.CreatedAt)
		return err
	}
	if clientCap || r.MaxRunningInLane > 0 {
		// Count and insert under advisory locks (lane, then client), so
		// concurrent requests on any API replica cannot all pass the caps.
		err = pgx.BeginFunc(ctx, d.DB, func(tx pgx.Tx) error {
			if r.MaxRunningInLane > 0 {
				var running int
				if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
					"fbs:lane:"+topics.LaneName(r.Lane)); err != nil {
					return err
				}
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE lane = $1 AND status IN ('running','finalizing')`,
					int16(r.Lane)).Scan(&running); err != nil {
					return err
				}
				if running >= r.MaxRunningInLane {
					return ErrLaneFull
				}
			}
			if clientCap {
				var running int
				if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
					"fbs:client:"+r.ClientID.String()); err != nil {
					return err
				}
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE api_client_id = $1 AND status IN ('running','finalizing')`,
					*r.ClientID).Scan(&running); err != nil {
					return err
				}
				if running >= maxRunning {
					return ErrTooManyJobs
				}
			}
			return insert(tx)
		})
		if errors.Is(err, ErrLaneFull) || errors.Is(err, ErrTooManyJobs) {
			return nil, false, err
		}
	} else {
		err = insert(d.DB)
	}
	if err != nil {
		if r.IdempotencyKey != "" && r.ClientID != nil {
			if existing, e2 := d.byIdempotency(ctx, *r.ClientID, r.IdempotencyKey); e2 == nil {
				return existing, false, nil
			}
		}
		return nil, false, fmt.Errorf("dispatch: insert job: %w", err)
	}
	root := task.NewPage(id.String(), r.Lane, cm, r.PageRef, pageID, "", r.Limits)
	root.Hot = r.Hot
	if known && r.Kind == KindScheduled {
		// The page stage skips the page's HTML while its profile is fresh.
		root.GetPage().ProfileSeenAt = d.profileSeen(ctx, pageID)
	}
	roots := []*taskv1.Task{root}
	if len(r.Counts.Posts) > 0 && known {
		roots = append(roots, task.NewCounts(root, r.Counts.Posts, r.Counts.From))
	}
	for _, p := range r.Posts {
		pt, state := task.NewPost(root, p.Mode, p.Scope), jobs.PostPending
		if d.OneReading && r.Lane != taskv1.Lane_LANE_P0 {
			// Not while a task that brings the same reads it.
			_, leave, err := d.Jobs.ReadBy(ctx, p.Scope.PostId, jobs.ReadingOf(pt, d.NewPosts, time.Now()))
			if err != nil {
				d.fail(ctx, id, err)
				return nil, false, err
			}
			if leave {
				state = jobs.PostSkipped
				metrics.PostsBeingRead.WithLabelValues("refresh").Inc()
			}
		}
		if state == jobs.PostPending && d.JoinQueued && r.Lane == taskv1.Lane_LANE_P1 {
			// Not while a task that would read it waits for its turn.
			by, err := d.Jobs.JoinWaiting(ctx, p.Scope.PostId, jobs.WaitingTask(pt, d.NewPosts, time.Now()))
			if err != nil {
				d.fail(ctx, id, err)
				return nil, false, err
			}
			if by != "" {
				state = jobs.PostSkipped
				metrics.PostsJoined.WithLabelValues("refresh").Inc()
			}
		}
		if state == jobs.PostPending {
			roots = append(roots, pt)
		}
		// Coverage of refreshed posts is reported with the job's.
		if _, err := d.Jobs.SetPost(ctx, id.String(), p.Scope.PostId, p.Scope.PostCreatedAt.AsTime().Unix(),
			p.Scope.ReportedCommentCount, state); err != nil {
			d.fail(ctx, id, err)
			return nil, false, err
		}
	}
	ids := make([]string, len(roots))
	recs := make([]*kgo.Record, len(roots))
	now := time.Now()
	for i, t := range roots {
		ids[i] = t.TaskId
		rec, err := d.Producer.Record(task.Topic(t, d.NewPosts, now), task.ScopeKey(t), t)
		if err != nil {
			d.fail(ctx, id, err)
			return nil, false, err
		}
		recs[i] = rec
	}
	if err := d.Jobs.Spawn(ctx, id.String(), ids...); err != nil {
		d.fail(ctx, id, err)
		return nil, false, err
	}
	if err := d.Producer.ProduceSync(ctx, recs...); err != nil {
		d.fail(ctx, id, err)
		return nil, false, fmt.Errorf("dispatch: produce: %w", err)
	}
	return j, true, nil
}

func (d *Dispatcher) fail(ctx context.Context, id uuid.UUID, cause error) {
	b, _ := json.Marshal(map[string]string{"message": cause.Error()})
	_, _ = d.DB.Exec(context.WithoutCancel(ctx), `UPDATE jobs SET status = 'failed', error = $2, finished_at = now() WHERE job_id = $1`, id, b)
}

func (d *Dispatcher) byIdempotency(ctx context.Context, client uuid.UUID, key string) (*Job, error) {
	rows, err := d.DB.Query(ctx, selectJob+` WHERE api_client_id = $1 AND idempotency_key = $2`, client, key)
	if err != nil {
		return nil, err
	}
	return pgx.CollectExactlyOneRow(rows, scanJob)
}

const selectJob = `SELECT job_id, kind, lane, mode, page_ref, page_id, status, params, counters, completeness, error,
	created_at, finished_at FROM jobs`

func scanJob(row pgx.CollectableRow) (*Job, error) {
	var j Job
	var lane int16
	var counters []byte
	err := row.Scan(&j.ID, &j.Kind, &lane, &j.Mode, &j.PageRef, &j.PageID, &j.Status, &j.Params, &counters,
		&j.Completeness, &j.Error, &j.CreatedAt, &j.FinishedAt)
	if err != nil {
		return nil, err
	}
	j.Lane = topics.LaneName(taskv1.Lane(lane))
	if len(counters) > 0 {
		_ = json.Unmarshal(counters, &j.Counters)
	}
	return &j, nil
}

// Get loads a job, merging live counters from Redis while it runs.
func (d *Dispatcher) Get(ctx context.Context, id uuid.UUID) (*Job, error) {
	return d.get(ctx, selectJob+` WHERE job_id = $1`, id)
}

// Access is what a client may do with a job.
type Access int

const (
	// Read: the client made the job, or it is a scheduled job of a page
	// the client registered.
	Read Access = iota
	// Write: the client made the job. A scheduled job is shared by every
	// client registered to its page, so none of them alone may cancel it.
	Write
)

// GetFor returns job id if client may access it as asked (pgx.ErrNoRows
// otherwise, as for a missing job); a nil client is an admin.
func (d *Dispatcher) GetFor(ctx context.Context, id uuid.UUID, client *uuid.UUID, a Access) (*Job, error) {
	switch {
	case client == nil:
		return d.Get(ctx, id)
	case a == Write:
		return d.get(ctx, selectJob+` WHERE job_id = $1 AND api_client_id = $2`, id, *client)
	default:
		return d.get(ctx, selectJob+` WHERE job_id = $1 AND `+visibleTo(2), id, *client)
	}
}

func (d *Dispatcher) get(ctx context.Context, q string, args ...any) (*Job, error) {
	rows, err := d.DB.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	j, err := pgx.CollectExactlyOneRow(rows, scanJob)
	if err != nil {
		return nil, err
	}
	if j.Status == "running" || j.Status == "finalizing" || j.Status == "cancelling" {
		if st, err := d.Jobs.Status(ctx, j.ID.String()); err == nil {
			j.Counters = st.Counters
			p := st.Pending
			j.Pending = &p
		}
	}
	return j, nil
}

// List returns recent jobs, newest first.
func (d *Dispatcher) List(ctx context.Context, client *uuid.UUID, pageRef, status string, before time.Time, limit int) ([]*Job, error) {
	q := selectJob + ` WHERE created_at < $1`
	args := []any{before}
	if client != nil {
		args = append(args, *client)
		q += " AND " + visibleTo(len(args))
	}
	if pageRef != "" {
		args = append(args, pageRef)
		q += fmt.Sprintf(" AND page_ref = $%d", len(args))
	}
	if status != "" {
		args = append(args, status)
		q += fmt.Sprintf(" AND status = $%d", len(args))
	}
	args = append(args, limit)
	q += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d", len(args))
	rows, err := d.DB.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanJob)
}

// visibleTo is the condition on a jobs row that the client in parameter n
// may see it: the client made the job, or it is a scheduled job of a page
// the client registered.
func visibleTo(n int) string {
	return fmt.Sprintf(`(api_client_id = $%[1]d OR (api_client_id IS NULL AND EXISTS (
		SELECT 1 FROM page_registrations r JOIN page_schedule s ON s.page_ref = r.page_ref
		WHERE r.api_client_id = $%[1]d AND (s.page_ref = jobs.page_ref OR s.page_id = jobs.page_id))))`, n)
}

// Cancel flags a running job.
func (d *Dispatcher) Cancel(ctx context.Context, id uuid.UUID) error {
	tag, err := d.DB.Exec(ctx, `UPDATE jobs SET status = 'cancelling' WHERE job_id = $1 AND status IN ('running','queued')`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return pgx.ErrNoRows
	}
	return d.Jobs.Cancel(ctx, id.String())
}
