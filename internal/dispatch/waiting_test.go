package dispatch_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/dispatch"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

// A refresh due while a task that will read the post still waits is left to
// it: the job has nothing to do for that post. It is queued when that task
// brings less, for an on-demand job, and with crawler.join_queued_posts off.
func TestRefreshJoinsTheTaskThatWaits(t *testing.T) {
	db := testenv.Postgres(t)
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	tr := jobs.New(testenv.Redis(t))
	d := &dispatch.Dispatcher{DB: db, Jobs: tr, Producer: prod, BaseURL: "https://www.facebook.com",
		NewPosts: config.NewPosts{Enabled: true, MaxAge: 24 * time.Hour}, JoinQueued: true}
	ctx := context.Background()
	const post = 77
	// spawned is how many tasks a job with a refresh of the post starts with.
	spawned := func(lane taskv1.Lane, mode fbv1.CrawlMode, hot bool, count int64) (id string, n int64) {
		t.Helper()
		j, _, err := d.Create(ctx, dispatch.Request{Kind: dispatch.KindScheduled, PageRef: "v:brand", Mode: "incremental",
			Lane: lane, Hot: hot, Limits: &taskv1.Limits{IncludeComments: true},
			Posts: []dispatch.PostRoot{{Mode: mode, Scope: &taskv1.PostScope{PostId: post, PageId: 9, ReportedCommentCount: count,
				PostCreatedAt: timestamppb.New(time.Now().Add(-100 * time.Hour))}}}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		st, err := tr.Status(ctx, j.ID.String())
		if err != nil {
			t.Fatal(err)
		}
		return j.ID.String(), st.Spawned
	}
	const p0, p1 = taskv1.Lane_LANE_P0, taskv1.Lane_LANE_P1
	const news, whole = fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, fbv1.CrawlMode_CRAWL_MODE_RECRAWL
	first, n := spawned(p1, news, false, 5)
	if n != 2 {
		t.Fatalf("%d tasks, want the page and the post", n)
	}
	if _, n := spawned(p1, news, false, 8); n != 1 {
		t.Errorf("%d tasks while the post waits, want the page alone", n)
	}
	if w, ok, err := tr.WaitingFor(ctx, post); err != nil || !ok || w.Job != first || w.Count != 8 {
		t.Errorf("noted %+v (%v, %v), want the first job's task with the count 8", w, ok, err)
	}
	if _, n := spawned(p0, news, false, 9); n != 2 {
		t.Errorf("%d tasks on demand, want both", n)
	}
	_, n = spawned(p1, whole, false, 9)
	if n != 2 {
		t.Errorf("%d tasks for a whole read while one of what is new waits, want both", n)
	}
	if _, n := spawned(p1, news, true, 9); n != 2 {
		t.Errorf("%d tasks for a hot page while the post waits with the others, want both", n)
	}
	d.JoinQueued = false
	if _, n := spawned(p1, news, true, 9); n != 2 {
		t.Errorf("%d tasks with the switch off, want both", n)
	}
}

// A refresh due while the post's comments are being read is left to that
// reading, however long it takes, until it ends or breaks off.
func TestRefreshLeavesThePostToItsReader(t *testing.T) {
	db := testenv.Postgres(t)
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: testenv.Kafka(t), TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	tr := jobs.New(testenv.Redis(t))
	d := &dispatch.Dispatcher{DB: db, Jobs: tr, Producer: prod, BaseURL: "https://www.facebook.com",
		NewPosts: config.NewPosts{Enabled: true, MaxAge: 24 * time.Hour}, OneReading: true}
	ctx := context.Background()
	const post = 78
	refresh := func(lane taskv1.Lane, mode fbv1.CrawlMode, want int64) {
		t.Helper()
		j, _, err := d.Create(ctx, dispatch.Request{Kind: dispatch.KindScheduled, PageRef: "v:brand", Mode: "incremental",
			Lane: lane, Limits: &taskv1.Limits{IncludeComments: true},
			Posts: []dispatch.PostRoot{{Mode: mode, Scope: &taskv1.PostScope{PostId: post, PageId: 9, ReportedCommentCount: 5,
				PostCreatedAt: timestamppb.New(time.Now().Add(-100 * time.Hour))}}}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		st, err := tr.Status(ctx, j.ID.String())
		if err != nil || st.Spawned != want {
			t.Errorf("%v %v: %d tasks (%v), want %d", lane, mode, st.Spawned, err, want)
		}
		posts, err := tr.Posts(ctx, j.ID.String())
		if err != nil || len(posts) != 1 || (posts[0].State == jobs.PostSkipped) != (want == 1) {
			t.Errorf("%v %v: %+v (%v)", lane, mode, posts, err)
		}
	}
	const p0, p1, p2 = taskv1.Lane_LANE_P0, taskv1.Lane_LANE_P1, taskv1.Lane_LANE_P2
	const news, whole = fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL, fbv1.CrawlMode_CRAWL_MODE_RECRAWL
	refresh(p1, news, 2)
	page := task.NewPage("reader", p1, whole, "v:brand", 9, "", &taskv1.Limits{IncludeComments: true})
	pt := task.NewPost(page, whole, &taskv1.PostScope{PostId: post, PageId: 9, PostCreatedAt: timestamppb.New(time.Now().Add(-100 * time.Hour))})
	if err := tr.Spawn(ctx, "reader", pt.TaskId); err != nil {
		t.Fatal(err)
	}
	if _, leave, err := tr.StartReading(ctx, post, jobs.ReadingOf(pt, d.NewPosts, time.Now())); leave || err != nil {
		t.Fatalf("%v %v", leave, err)
	}
	refresh(p1, news, 1)
	refresh(p1, whole, 1)
	refresh(p2, whole, 1)
	refresh(p0, news, 2) // its client waits for it
	d.OneReading = false
	refresh(p1, news, 2)
	d.OneReading = true
	if err := tr.Cancel(ctx, "reader"); err != nil {
		t.Fatal(err)
	}
	refresh(p1, news, 2)
}
