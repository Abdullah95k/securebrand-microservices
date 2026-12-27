package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// A post whose comments a running job has read is counted once the persister
// has stored them. While replies may still wait it is complete only when all
// that Facebook counts is there. The job's end has the last word.
func TestReadPostsAreCountedBeforeTheJobEnds(t *testing.T) {
	db := testenv.Postgres(t)
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	admin := kadm.NewClient(prod.Client())
	names := []string{prod.Topic(topics.Job)}
	for _, n := range topics.Entity {
		names = append(names, prod.Topic(n))
	}
	defer func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_, _ = admin.DeleteTopics(cctx, names...)
	}()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	tr := jobs.New(testenv.Redis(t))
	group := prefix + "persister"
	f := &Finalizer{DB: db, Jobs: tr, Producer: prod, PersisterGroup: group, Timeout: time.Hour}
	_, err = store.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1})
	must(err)
	posted := time.Now().Add(-50 * time.Hour).UTC().Truncate(time.Second)
	job := func(status string) string {
		t.Helper()
		id := uuid.Must(uuid.NewV7())
		_, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, page_ref, page_id, params, status)
			VALUES ($1, 'scheduled', 2, 'incremental', 'v:read', 5005, '{}', $2)`, id, status)
		must(err)
		return id.String()
	}
	running, ended := job("running"), job("completed")
	type figures struct {
		state        string
		top, replies int64
		ratio        float32
	}
	four := int64(4)
	unread := figures{state: "none", top: -1, replies: -1, ratio: -1}
	posts := []struct {
		name         string
		job, state   string
		reported     *int64
		top, replies int
		want         figures
	}{
		{"all of it stored", running, jobs.PostComplete, &four, 3, 1, figures{"complete", 3, 1, 1}},
		{"replies still wait", running, jobs.PostComplete, &four, 3, 0, figures{"partial", 3, 0, 0.75}},
		{"at the job's cap", running, jobs.PostCapped, &four, 1, 0, figures{"partial", 1, 0, 0.25}},
		{"cut short by the wall", running, jobs.PostTruncated, &four, 1, 0, figures{"truncated", 1, 0, 0.25}},
		{"no count from Facebook", running, jobs.PostComplete, nil, 2, 0, figures{"complete", 2, 0, 1}},
		{"read by a job that ended", ended, jobs.PostComplete, &four, 3, 1, unread},
		{"not read", "", "", &four, 3, 1, unread},
	}
	id := func(i int) int64 { return int64(9101 + i) }
	for i, p := range posts {
		_, err := db.Exec(ctx, `WITH x AS (INSERT INTO post_index (post_id, page_id, post_created_at) VALUES ($1, 5005, $2))
			INSERT INTO posts (post_id, post_created_at, page_id, post_type, comment_count_total, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, 5005, 'status', $3, '\x01', now(), now())`, id(i), posted, p.reported)
		must(err)
		for n := range p.top + p.replies {
			_, err := db.Exec(ctx, `INSERT INTO comments (comment_id, post_id, post_created_at, page_id, depth, content_hash, first_seen_at, last_seen_at)
				VALUES ($1, $2, $3, 5005, $4, '\x01', now(), now())`, id(i)*10+int64(n), id(i), posted, max(0, n-p.top+1))
			must(err)
		}
		if p.job != "" {
			must(tr.PostRead(ctx, p.job, id(i), p.state))
		}
	}
	must(tr.PostRead(ctx, running, 777, jobs.PostComplete)) // a post never stored
	must(tr.PostRead(ctx, "", id(6), jobs.PostComplete))    // a task outside any job
	check := func(when string, i int, want figures) {
		t.Helper()
		var got figures
		var synced bool
		must(db.QueryRow(ctx, `SELECT comments_state, coalesce(comments_collected, -1), coalesce(replies_collected, -1), coalesce(completeness, -1),
			comments_synced_at IS NOT NULL FROM posts WHERE post_id = $1`, id(i)).Scan(&got.state, &got.top, &got.replies, &got.ratio, &synced))
		if got != want || synced != (want != unread) {
			t.Errorf("%s, %s: %+v (synced %v), want %+v", when, posts[i].name, got, synced, want)
		}
	}
	waiting := func(when string, want int) {
		t.Helper()
		r, err := tr.PostsRead(ctx, 100)
		must(err)
		if len(r) != want {
			t.Errorf("%s: %d readings wait, want %d", when, len(r), want)
		}
	}

	// The persister hasn't stored everything yet.
	b := prod.NewBatch()
	must(b.AddProto(ctx, topics.Comment, "k", &fbv1.Comment{CommentId: 1}))
	must(b.Wait(ctx))
	must(f.Tick(ctx))
	for i := range posts {
		check("before the persister", i, unread)
	}
	// Read once more meanwhile: this reading isn't among those taken.
	must(tr.PostRead(ctx, running, id(0), jobs.PostTruncated))
	caughtUp := func() {
		t.Helper()
		ends, err := admin.ListEndOffsets(ctx, names...)
		must(err)
		must(admin.CommitAllOffsets(ctx, group, ends.Offsets()))
	}
	caughtUp()
	waiting("before the tick", 7)
	taken := f.pending[0]
	f.pending = nil // without the second reading, which the next tick takes
	must(f.countRead(ctx, taken.reads))
	for i, p := range posts {
		check("counted", i, p.want)
	}
	waiting("counted", 1)
	f.held = nil
	must(f.Tick(ctx))
	check("read again", 0, figures{"truncated", 3, 1, 1})
	waiting("all taken", 0)
	if len(f.pending) != 0 || len(f.held) != 0 {
		t.Errorf("%d batches and %d readings are still held", len(f.pending), len(f.held))
	}

	// The job ends in the tick that takes the last reading.
	_, err = tr.SetPost(ctx, running, id(1), posted.Unix(), 4, jobs.PostComplete)
	must(err)
	must(tr.Spawn(ctx, running, "task"))
	must(tr.PostRead(ctx, running, id(1), jobs.PostComplete))
	_, err = tr.Done(ctx, running, "task", nil)
	must(err)
	must(f.Tick(ctx))
	check("the job ended", 1, figures{"complete", 3, 0, 0.75})
	waiting("the job ended", 0)
	var status string
	must(db.QueryRow(ctx, `SELECT status FROM jobs WHERE job_id = $1`, running).Scan(&status))
	if status != "completed" {
		t.Errorf("the job is %s", status)
	}
}
