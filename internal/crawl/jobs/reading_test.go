package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
)

// Who goes on with a post when two would read it: the one under way, unless
// the other brings more or is read sooner. One that brings less, or comes
// later, never takes the post from it.
func TestStartReading(t *testing.T) {
	m := miniredis.RunT(t)
	tr := New(redis.NewClient(&redis.Options{Addr: m.Addr()}))
	ctx := context.Background()
	whole := func(line int, seq uint32) Reading {
		return Reading{Full: true, Replies: true, Line: line, Seq: seq, Begun: seq > 0}
	}
	news := func(line int, seq uint32) Reading { r := whole(line, seq); r.Full = false; return r }
	bare := func(r Reading) Reading { r.Replies = false; return r }
	const leaves, takes, beside = "leaves", "takes", "beside"
	for i, c := range []struct {
		name       string
		cur, other Reading
		want       string
	}{
		{"the same again", whole(lineP1, 3), whole(lineP1, 0), leaves},
		{"what is new, while it is read whole", whole(lineP1, 3), news(lineP1, 0), leaves},
		{"what is new, begun before it was read whole", whole(lineP1, 0), news(lineP1, 4), leaves},
		{"what is new, while what is new is read", news(lineP1, 1), news(lineP1, 0), leaves},
		{"what is new, begun beside another such reading", news(lineP1, 5), news(lineP1, 2), takes},
		{"the whole post, while what is new is read", news(lineP1, 1), whole(lineP1, 0), takes},
		{"another that is further", whole(lineP1, 3), whole(lineP1, 7), takes},
		{"another that is less far", whole(lineP1, 7), whole(lineP1, 3), leaves},
		{"a history", whole(lineP1, 0), whole(lineP2, 9), leaves},
		{"a check, while a history is read", whole(lineP2, 9), whole(lineP1, 0), takes},
		{"a hot page's check, while the post is read with the others", whole(lineP1, 9), whole(lineNew, 0), takes},
		{"on demand", whole(lineNew, 9), whole(lineP0, 0), takes},
		{"a check, while the post is read on demand", whole(lineP0, 0), whole(lineNew, 9), leaves},
		{"a hot page's new comments, while the post is read whole with the others", whole(lineP1, 3), news(lineNew, 0), beside},
		{"with replies, while it is read without", bare(whole(lineP1, 3)), whole(lineP1, 0), takes},
		{"without replies", whole(lineP1, 3), bare(whole(lineP1, 0)), leaves},
	} {
		post := int64(i + 1)
		c.cur.Job, c.cur.Lineage, c.cur.Task = "j", "l", "t"
		c.other.Job, c.other.Lineage, c.other.Task = "k", "m", "u"
		for _, r := range []Reading{c.cur, c.other} {
			if err := tr.Spawn(ctx, r.Job, r.Task); err != nil {
				t.Fatal(err)
			}
		}
		if _, leave, err := tr.StartReading(ctx, post, c.cur); leave || err != nil {
			t.Fatalf("%s: the first doesn't read: %v", c.name, err)
		}
		if _, leave, err := tr.ReadBy(ctx, post, c.other); err != nil || leave != (c.want == leaves) {
			t.Errorf("%s: asked before: leaves %v (%v), want %s", c.name, leave, err, c.want)
		}
		cur, leave, err := tr.StartReading(ctx, post, c.other)
		if err != nil {
			t.Fatal(err)
		}
		if leave != (c.want == leaves) || leave && cur.Job != "j" {
			t.Errorf("%s: leaves %v to %+v, want %s", c.name, leave, cur, c.want)
		}
		noted, _, _ := tr.ReadingUnderWay(ctx, post)
		if (noted.Lineage == "m") != (c.want == takes) {
			t.Errorf("%s: %q reads now, want that it %s", c.name, noted.Lineage, c.want)
		}
		if c.want != takes {
			continue
		}
		// The one it took the post from ends at its next turn, unless it still
		// has to read what the other won't.
		_, leave, err = tr.StartReading(ctx, post, c.cur)
		if want := c.other.Full; leave != want || err != nil {
			t.Errorf("%s: the first leaves the post then: %v (%v), want %v", c.name, leave, err, want)
		}
	}
}

// A reading holds the post only while its job counts on it, and in the lines
// read first no longer than their topics keep a task.
func TestReadingUnderWay(t *testing.T) {
	m := miniredis.RunT(t)
	tr := New(redis.NewClient(&redis.Options{Addr: m.Addr()}))
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const post = 5
	reading := func(job, task string, seq uint32, line int) Reading {
		return Reading{Job: job, Lineage: "of " + job, Task: task, Full: true, Line: line, Seq: seq, Begun: seq > 0}
	}
	start := func(r Reading) {
		t.Helper()
		must(tr.Spawn(ctx, r.Job, r.Task))
		if _, leave, err := tr.StartReading(ctx, post, r); leave || err != nil {
			t.Fatalf("%s doesn't read (%v)", r.Job, err)
		}
	}
	busy := func(want bool) {
		t.Helper()
		if _, leave, err := tr.ReadBy(ctx, post, reading("other", "o", 0, lineP1)); leave != want || err != nil {
			t.Fatalf("the post is being read: %v (%v), want %v", leave, err, want)
		}
	}
	busy(false)
	start(reading("a", "a0", 0, lineP1))
	busy(true)
	// Its next segment waits for its turn.
	must(tr.Spawn(ctx, "a", "a1"))
	must(tr.ReadingGoesOn(ctx, post, reading("a", "a1", 1, lineP1)))
	_, err := tr.Done(ctx, "a", "a0", nil)
	must(err)
	busy(true)
	// Given up, or ended by a crawler that died before it took the note away.
	_, err = tr.Done(ctx, "a", "a1", nil)
	must(err)
	busy(false)

	start(reading("b", "b0", 0, lineP1))
	must(tr.Cancel(ctx, "b")) // as the reaper does with a job it closes
	busy(false)

	// Another's end or next segment leaves the note alone.
	start(reading("c", "c0", 0, lineP1))
	must(tr.EndReading(ctx, post, "of b"))
	must(tr.ReadingGoesOn(ctx, post, reading("b", "b1", 1, lineP1)))
	busy(true)
	must(tr.EndReading(ctx, post, "of c"))
	busy(false)

	start(reading("d", "d0", 0, lineP1))
	m.FastForward(3 * 24 * time.Hour)
	busy(true)
	must(tr.EndReading(ctx, post, "of d"))
	start(reading("e", "e0", 0, lineNew))
	m.FastForward(23 * time.Hour)
	busy(true)
	must(tr.ReadingGoesOn(ctx, post, reading("e", "e0", 0, lineNew))) // a turn
	m.FastForward(23 * time.Hour)
	busy(true)
	m.FastForward(2 * time.Hour)
	busy(false)
}

func TestReadingOf(t *testing.T) {
	now := time.Now()
	c := config.NewPosts{Enabled: true, MaxAge: 24 * time.Hour}
	of := func(lane taskv1.Lane, mode fbv1.CrawlMode, age time.Duration, hot bool) Reading {
		page := task.NewPage("j", lane, mode, "v:x", 9, "", &taskv1.Limits{IncludeReplies: true})
		page.Hot = hot
		return ReadingOf(task.NewPost(page, mode, &taskv1.PostScope{PostId: 1, PostCreatedAt: timestamppb.New(now.Add(-age))}), c, now)
	}
	const full, news = fbv1.CrawlMode_CRAWL_MODE_FULL, fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL
	const p0, p1, p2 = taskv1.Lane_LANE_P0, taskv1.Lane_LANE_P1, taskv1.Lane_LANE_P2
	for _, x := range []struct {
		r    Reading
		line int
		full bool
	}{
		{of(p0, full, time.Hour, false), lineP0, true},
		{of(p1, news, time.Hour, false), lineNew, false},
		{of(p1, full, 90*time.Hour, false), lineP1, true},
		{of(p1, fbv1.CrawlMode_CRAWL_MODE_RECRAWL, 90*time.Hour, true), lineNew, true},
		{of(p2, full, time.Hour, true), lineP2, true},
	} {
		if x.r.Line != x.line || x.r.Full != x.full || !x.r.Replies || x.r.Begun || x.r.Task == "" || x.r.Lineage == "" {
			t.Errorf("%+v, want line %d and whole %v", x.r, x.line, x.full)
		}
	}
}

// What a job that leaves a post to another's reading still tells of it.
func TestLeavePost(t *testing.T) {
	m := miniredis.RunT(t)
	tr := New(redis.NewClient(&redis.Options{Addr: m.Addr()}))
	ctx := context.Background()
	for i, c := range []struct {
		state       string // the job's, before
		read, begun bool   // it has read some of the post; the task that leaves has
		want        string
		tells       bool
	}{
		{PostPending, false, false, PostSkipped, false},
		{PostPending, true, true, PostSkipped, false},
		{PostPending, true, false, PostSkipped, false}, // its first try left no checkpoint
		{PostComplete, true, false, PostComplete, true},
		{PostTruncated, true, false, PostTruncated, true},
		{PostComplete, true, true, PostSkipped, false}, // the whole read that followed had begun
	} {
		post := int64(i + 1)
		if _, err := tr.SetPost(ctx, "j", post, 1, 5, c.state); err != nil {
			t.Fatal(err)
		}
		if c.read {
			if err := tr.ReadBegan(ctx, "j", time.Now(), post); err != nil {
				t.Fatal(err)
			}
		}
		if err := tr.LeavePost(ctx, "j", post, c.begun); err != nil {
			t.Fatal(err)
		}
		posts, err := tr.Posts(ctx, "j")
		if err != nil {
			t.Fatal(err)
		}
		reads, err := tr.Reads(ctx, "j")
		if err != nil {
			t.Fatal(err)
		}
		_, tells := reads[post]
		for _, p := range posts {
			if p.PostID == post && (p.State != c.want || tells != c.tells) {
				t.Errorf("%+v: %q, tells of its reading %v", c, p.State, tells)
			}
		}
	}
}
