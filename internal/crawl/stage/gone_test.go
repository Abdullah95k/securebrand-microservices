package stage

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbtest"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// goneEnv is a page with its posts stored, some of them with comments.
type goneEnv struct {
	*Deps
	brokers []string
	t       *testing.T
	fb      *fbtest.Env
	page    *fakefb.Page
	posts   []*fakefb.Post // newest first, every one with comments stored
	bare    *fakefb.Post   // the oldest: no comment of it is stored
	now     time.Time
	jobs    int
	lane    taskv1.Lane // of what read reads

	failing bool
}

func newGoneEnv(t *testing.T, posts int) *goneEnv {
	t.Helper()
	env := fbtest.New(t, fbtest.Options{Spec: fakefb.Spec{Seed: 7, Pages: 1, PostsPerPage: posts, PostSpacing: 19 * time.Hour, MaxComments: 3}})
	d, brokers := stageOn(t, env)
	d.DB = testenv.Postgres(t)
	e := &goneEnv{Deps: d, brokers: brokers, t: t, fb: env, page: env.World.Pages()[0], now: time.Now().UTC(), lane: taskv1.Lane_LANE_P1}
	d.Now = func() time.Time { return e.now }
	e.posts = slices.Clone(e.page.Posts)
	slices.SortFunc(e.posts, func(a, b *fakefb.Post) int { return b.CreatedAt.Compare(a.CreatedAt) })
	for i, p := range e.posts {
		for _, table := range []string{"posts", "comments"} {
			if err := store.EnsurePartitionFor(context.Background(), d.DB, table, p.CreatedAt); err != nil {
				t.Fatal(err)
			}
		}
		if len(p.Comments) == 0 {
			if err := env.World.AddComments(p.ID, 1); err != nil {
				t.Fatal(err)
			}
		}
		e.exec(`INSERT INTO posts (post_created_at, post_id, page_id, post_type, text, feedback_id, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, $3, 'status', 'text', $4, '\x01', $1, $1)`, p.CreatedAt, p.ID, e.page.ID, parse.FeedbackID(p.ID))
		e.exec(`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES ($1, $2, $3)`, p.ID, e.page.ID, p.CreatedAt)
		if i < len(e.posts)-1 {
			e.exec(`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, content_hash, first_seen_at, last_seen_at)
				VALUES ($1, $2, $3, $4, 0, '\x01', now(), now())`, p.CreatedAt, p.ID, p.ID*10, e.page.ID)
		}
	}
	e.bare, e.posts = e.posts[len(e.posts)-1], e.posts[:len(e.posts)-1]
	return e
}

func (e *goneEnv) exec(q string, args ...any) {
	e.t.Helper()
	if _, err := e.DB.Exec(context.Background(), q, args...); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
}

func (e *goneEnv) root() *taskv1.Task {
	e.jobs++
	return task.NewPage(fmt.Sprintf("job-%d", e.jobs), taskv1.Lane_LANE_P1, incremental, "v:"+e.page.Vanity, e.page.ID, "",
		&taskv1.Limits{IncludeComments: true})
}

// read reads a post's comments.
func (e *goneEnv) read(p *fakefb.Post) Outcome {
	e.t.Helper()
	pt := task.NewPost(e.root(), full, &taskv1.PostScope{PostId: p.ID, PageId: e.page.ID,
		PostCreatedAt: timestamppb.New(p.CreatedAt), FeedbackId: parse.FeedbackID(p.ID), ReportedCommentCount: 1})
	pt.EnqueuedAt = timestamppb.New(e.now)
	pt.Lane = e.lane
	return e.stage(pt)
}

// stage runs a post task.
func (e *goneEnv) stage(t *taskv1.Task) Outcome {
	e.t.Helper()
	if e.failing {
		freshSession(e.t, e.Deps, e.fb) // the last one is resting
	}
	return (&PostStage{D: e.Deps}).Run(context.Background(), t)
}

func (e *goneEnv) fail(f fakefb.Faults) {
	e.failing = true
	e.fb.Fake.SetFaults(f)
}

// scan ends a check of the page's timeline that gave seen and went back three
// days, and runs what it asks for, to its end.
func (e *goneEnv) scan(whole bool, seen ...*fakefb.Post) (requests int64) {
	e.t.Helper()
	ctx, root := context.Background(), e.root()
	var bundles []parse.PostBundle
	for _, p := range seen {
		bundles = append(bundles, parse.PostBundle{Post: &fbv1.Post{PostId: p.ID}})
	}
	if err := e.saw(ctx, root, e.now, bundles); err != nil {
		e.t.Fatal(err)
	}
	return e.run(e.timelineEnd(ctx, root, e.page.ID, e.now.Add(-refreshHorizon), whole)...)
}

func (e *goneEnv) run(ts ...*taskv1.Task) (requests int64) {
	e.t.Helper()
	for n := 0; len(ts) > 0; n++ {
		if n > 50 {
			e.t.Fatal("it doesn't end")
		}
		out := e.stage(ts[0])
		requests += out.Counters["requests"]
		ts = append(ts[1:], out.FollowUps...)
		switch out.Result {
		case Done:
		case Continue, Retry:
			ts = append(ts, out.Next)
		default:
			e.t.Fatalf("outcome %+v", out)
		}
	}
	return requests
}

// is lists the posts known as missing, gone or asked for, by their place.
func (e *goneEnv) is(state string) []int {
	e.t.Helper()
	rows, err := e.DB.Query(context.Background(), `SELECT post_id FROM post_index WHERE `+map[string]string{
		"noted": "missing_since IS NOT NULL AND gone_at IS NULL", "gone": "gone_at IS NOT NULL", "there": "missing_since IS NULL AND missing_asked_at IS NOT NULL"}[state])
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := []int{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, slices.IndexFunc(append(slices.Clone(e.posts), e.bare), func(p *fakefb.Post) bool { return p.ID == id }))
	}
	slices.Sort(out)
	return out
}

func (e *goneEnv) want(when, state string, want ...int) {
	e.t.Helper()
	if got := e.is(state); !slices.Equal(got, want) {
		e.t.Errorf("%s: %s %v, want %v", when, state, got, want)
	}
}

func (e *goneEnv) remove(places ...int) (restore func()) {
	var ids []int64
	for _, i := range places {
		ids = append(ids, e.posts[i].ID)
	}
	return e.fb.World.RemovePosts(ids...)
}

// A reading that is told a post isn't there only notes it; the same answer
// half an hour later marks it. An answer in between that it is there starts
// all over.
func TestGoneTakesTwoReadings(t *testing.T) {
	e := newGoneEnv(t, 14)
	restore := e.remove(8)
	e.read(e.posts[8])
	e.want("one reading", "noted", 8)
	e.now = e.now.Add(askAgain - time.Minute)
	e.read(e.posts[8])
	e.want("the next one at once", "gone")
	restore()
	e.read(e.posts[8])
	e.want("it was there", "noted")
	e.remove(8)
	e.now = e.now.Add(time.Hour)
	e.read(e.posts[8])
	e.want("one reading again", "gone")
	since := e.now
	e.now = e.now.Add(askAgain)
	if out := e.read(e.posts[8]); out.Counters["posts_unavailable"] != 1 {
		t.Errorf("counted %v", out.Counters)
	}
	e.want("the second", "gone", 8)
	var at time.Time
	if err := e.DB.QueryRow(context.Background(), `SELECT missing_since FROM post_index WHERE post_id = $1`, e.posts[8].ID).Scan(&at); err != nil {
		t.Fatal(err)
	}
	if at.Sub(since).Abs() > time.Millisecond {
		t.Errorf("missing since %v, want the first reading's %v", at, since)
	}

	// The report is lost: the next reading makes it again. Once it is stored,
	// none does.
	for _, want := range []int{1, 2, 2} {
		if n := len(e.said()); n != want {
			t.Errorf("reported %d times, want %d", n, want)
		}
		if want == 2 {
			e.exec(`UPDATE posts SET status = 'unavailable' WHERE post_id = $1`, e.posts[8].ID)
		}
		e.now = e.now.Add(24 * time.Hour)
		e.read(e.posts[8])
	}
	e.want("read again", "gone", 8)

	// Or the page's next check asks again.
	e.remove(3)
	e.read(e.posts[3])
	e.now = e.now.Add(askAgain)
	e.scan(true, e.posts[:4]...) // a scan that saw it: it is there
	e.want("in the timeline", "noted")
	e.read(e.posts[3])
	e.now = e.now.Add(askAgain)
	e.scan(false)
	e.want("the check asked", "gone", 3, 8)
}

// Walls, errors, answers without data and sessions that are given no comments
// say nothing about a post, however often they come.
func TestWhatIsNoSignThatAPostIsGone(t *testing.T) {
	for name, fault := range map[string]func(e *goneEnv){
		"a login wall": func(e *goneEnv) { e.fail(fakefb.Faults{LoginWall: true}) },
		"rate limits":  func(e *goneEnv) { e.fail(fakefb.Faults{RateLimitEvery: 1}) },
		// As if Facebook said so of every post.
		"every post is": func(e *goneEnv) {
			var all []int
			for i := range e.posts {
				all = append(all, i)
			}
			e.remove(all...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newGoneEnv(t, 8)
			fault(e)
			for range 3 {
				e.read(e.posts[5])
				e.now = e.now.Add(time.Hour)
				e.scan(true)
				e.want(name, "gone")
			}
			// Missing from the timeline, they wait to be asked for.
			if got := e.is("noted"); len(got) < 2 || slices.Contains(got, 5) {
				t.Errorf("noted %v", got)
			}
		})
	}
}

// A post that Facebook never gave comments of isn't marked by its answers
// alone, only when its page's timeline doesn't have it either.
func TestPostWithoutCommentsNeedsTheTimeline(t *testing.T) {
	e := newGoneEnv(t, 5)
	e.fb.World.RemovePosts(e.bare.ID)
	for range 3 {
		e.read(e.bare)
		e.now = e.now.Add(time.Hour)
	}
	e.want("no comment", "noted")
	e.want("no comment", "gone")
	e.exec(`UPDATE post_index SET missing_since = $2 WHERE post_id = $1`, e.bare.ID, e.now) // as a scan notes it
	e.scan(false)
	e.want("and not in the timeline", "gone", 4)
}

// A mass deletion comes through whole from one post of it, new or old, past a
// few that stayed, and its end does too. The posts around it stay visible.
func TestNeighboursOfAGonePost(t *testing.T) {
	e := newGoneEnv(t, 30)
	e.Cfg.Crawler.YieldPages = 4 // in several segments
	gone := []int{5, 6, 7, 10, 11, 12, 13, 14, 17}
	restore := e.remove(gone...)
	e.read(e.posts[12])
	e.now = e.now.Add(askAgain)
	e.scan(true, e.posts[:4]...)
	e.want("mass deletion", "gone", gone...)
	e.want("mass deletion", "noted")
	e.want("the ones around", "there", 2, 3, 4, 8, 9, 15, 16, 18, 19, 20)

	// Nobody asks again for what is known.
	e.now = e.now.Add(3 * time.Hour)
	if n := e.scan(true, e.posts[:4]...); n != 0 {
		t.Errorf("%d requests with nothing new", n)
	}

	restore()
	e.read(e.posts[11]) // queues this:
	e.run(task.NewMissing(e.root(), e.page.ID, e.posts[11].ID))
	e.want("they are back", "gone")
}

// The timeline leaves posts out that are there: they stay visible, three of
// them end the round, and none is asked for again within a day.
func TestTimelineThatLeavesPostsOut(t *testing.T) {
	e := newGoneEnv(t, 12)
	e.read(e.posts[9]) // the session's page load, which counts as a request
	if n := e.scan(false); n != 0 {
		t.Errorf("a scan that didn't end asked %d times", n)
	}
	e.want("a scan that didn't end", "noted")
	within := func() (n int) {
		for _, p := range e.posts {
			if !p.CreatedAt.Before(e.now.Add(-refreshHorizon)) && p.CreatedAt.Before(e.now.Add(-timelineLag)) {
				n++
			}
		}
		return n
	}()
	if within < 3 {
		t.Fatalf("only %d posts in the stretch", within)
	}
	if n := e.scan(true); n != 3 {
		t.Errorf("%d requests, want 3", n)
	}
	e.want("they are there", "gone")
	if got := e.is("there"); len(got) != 3 {
		t.Errorf("there: %v", got)
	}
	e.now = e.now.Add(time.Hour)
	left := len(e.is("noted"))
	if n := e.scan(true); n != int64(min(left, 3)) {
		t.Errorf("%d requests an hour later, want one for each of the %d not asked for", n, left)
	}
	// However many it leaves out, a check asks for three.
	e.exec(`UPDATE post_index SET missing_since = $1, missing_asked_at = NULL`, e.now)
	if n := e.scan(false, e.posts[0]); n != 3 {
		t.Errorf("%d requests, want 3", n)
	}
}

// A check that has to give up goes on from where it stopped at the next one.
func TestGivingUpKeepsThePlace(t *testing.T) {
	e := newGoneEnv(t, 14)
	e.remove(6, 7, 8, 9)
	mt := task.NewMissing(e.root(), e.page.ID, e.posts[7].ID)
	e.exec(`UPDATE post_index SET missing_since = $2, missing_asked_at = $2, gone_at = $2 WHERE post_id = $1`, e.posts[7].ID, e.now)
	e.fail(fakefb.Faults{RateLimitEvery: 1})
	e.run(mt)
	e.want("given up", "noted", 7)
	e.fail(fakefb.Faults{})
	e.now = e.now.Add(time.Hour)
	e.scan(false)
	e.want("the next check", "gone", 6, 7, 8, 9)
}

// What a job in another line finds gone is marked at once, and the page's next
// check goes on from it. One that is there by then is reported back.
func TestGoneInAnotherLine(t *testing.T) {
	for _, lane := range []taskv1.Lane{taskv1.Lane_LANE_P0, taskv1.Lane_LANE_P2} {
		e := newGoneEnv(t, 14)
		e.lane = lane
		restore := e.remove(6, 7, 8)
		for range 2 {
			e.read(e.posts[7])
			e.now = e.now.Add(askAgain)
		}
		e.want("two readings", "noted", 7)
		if got := e.said(); !slices.Equal(got, []string{"7 unavailable"}) {
			t.Errorf("%v: said %v", lane, got)
		}
		e.exec(`UPDATE posts SET status = 'unavailable', unavailable_at = $2 WHERE post_id = $1`, e.posts[7].ID, e.now) // the persister
		if lane == taskv1.Lane_LANE_P2 {
			restore()
			e.scan(false)
			e.want("back before the check", "gone")
			if got := e.said(); !slices.Equal(got, []string{"7 unavailable", "7 visible"}) {
				t.Errorf("%v: said %v", lane, got)
			}
			continue
		}
		e.scan(false)
		e.want("the check went on", "gone", 6, 7, 8)
	}
}

// A scan that sees a post that was gone reports it back: it may not publish
// it for itself.
func TestScanReportsWhatIsBack(t *testing.T) {
	e := newGoneEnv(t, 14)
	e.exec(`UPDATE post_index SET missing_since = $1, missing_asked_at = $1, gone_at = $1 WHERE post_id = ANY($2)`,
		e.now.Add(-time.Hour), []int64{e.posts[8].ID, e.posts[9].ID})
	e.scan(false, e.posts[3], e.posts[8])
	e.want("one seen, its neighbour asked", "gone")
	if got := e.said(); !slices.Equal(got, []string{"8 visible", "9 visible"}) {
		t.Errorf("said %v", got)
	}
}

// said lists the statuses published, by the posts' places.
func (e *goneEnv) said() (out []string) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	topic := e.Producer.Topic(topics.Post)
	ends, err := kadm.NewClient(e.Producer.Client()).ListEndOffsets(ctx, topic)
	if err != nil {
		e.t.Fatal(err)
	}
	var n int64
	ends.Each(func(o kadm.ListedOffset) { n += o.Offset })
	if n == 0 {
		return nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	for n > 0 && ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			n--
			p := &fbv1.Post{}
			if err := proto.Unmarshal(r.Value, p); err != nil {
				e.t.Fatal(err)
			}
			if !p.StatusOnly || p.StatusSince == nil || p.PostId != p.PageId {
				e.t.Errorf("not a status that an older version passes over: %v", p)
			}
			i := slices.IndexFunc(e.posts, func(q *fakefb.Post) bool { return q.ID == p.StatusPostId })
			out = append(out, fmt.Sprintf("%d %s", i, strings.ToLower(strings.TrimPrefix(p.Status.String(), "POST_STATUS_"))))
		})
	}
	slices.Sort(out)
	return out
}

// With the switch off nothing is noted, asked for or marked.
func TestGonePostsOff(t *testing.T) {
	e := newGoneEnv(t, 5)
	e.Cfg.Crawler.GonePosts = false
	e.remove(1, 2)
	e.read(e.posts[1])
	e.now = e.now.Add(time.Hour)
	e.read(e.posts[1])
	if n := e.scan(true); n != 0 {
		t.Errorf("%d requests", n)
	}
	if out := (&PostStage{D: e.Deps}).Run(context.Background(), task.NewMissing(e.root(), e.page.ID, 0)); out.Result != Done || len(out.Counters) > 0 {
		t.Errorf("a waiting task: %+v", out)
	}
	e.want("off", "noted")
	e.want("off", "gone")
}

func TestSawTheWholeScan(t *testing.T) {
	d := &Deps{Ckpt: checkpoint.New(testenv.Redis(t))}
	ctx, at := context.Background(), time.UnixMilli(1_800_000_000_123)
	if began, posts, err := d.Ckpt.Seen(ctx, "a"); err != nil || !began.IsZero() || len(posts) > 0 {
		t.Fatalf("an unknown scan: %v %v %v", began, posts, err)
	}
	for i, ids := range [][]int64{{3, 1}, nil, {1, 7}} {
		if err := d.Ckpt.Saw(ctx, "a", at.Add(time.Duration(i)*time.Minute), ids); err != nil {
			t.Fatal(err)
		}
	}
	began, posts, err := d.Ckpt.Seen(ctx, "a")
	if slices.Sort(posts); err != nil || !began.Equal(at) || !slices.Equal(posts, []int64{1, 3, 7}) {
		t.Fatalf("%v %v %v", began, posts, err)
	}
}
