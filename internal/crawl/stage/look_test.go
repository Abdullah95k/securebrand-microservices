package stage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbtest"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
)

// lookEnv is a page that checks have been reading: every post's comments were
// read to the end.
type lookEnv struct {
	*goneEnv
	read map[int64]bool // posts with a record of their reading
}

func newLookEnv(t *testing.T, every time.Duration) *lookEnv {
	t.Helper()
	e := &lookEnv{goneEnv: newGoneEnv(t, 12), read: map[int64]bool{}}
	e.Cfg.Crawler.FullLookEvery = every
	e.Cfg.Crawler.TimelinePageSize = 3 // what Facebook gives of the 10 asked for
	// Each check says for itself which posts it wants read.
	e.Cfg.Crawler.JoinQueuedPosts, e.Cfg.Crawler.OneReadingPerPost = false, false
	first, _ := e.check("the first scan", nil)
	for post, p := range first {
		e.wasRead(post, p.Reported)
	}
	return e
}

func (e *lookEnv) wasRead(post, comments int64) {
	e.t.Helper()
	at := e.now.Unix()
	if err := e.Ckpt.SetPost(context.Background(), post, checkpoint.PostCache{Reported: comments, NewestComment: at,
		ThreadsComplete: true, ReadAt: at, FullAt: at}); err != nil {
		e.t.Fatal(err)
	}
	e.read[post] = true
}

// check runs a check of the page to its end. It returns what the check
// decided on each post, and how many answers of the timeline it took.
func (e *lookEnv) check(when string, change func(*taskv1.Task)) (map[int64]jobs.PostState, int64) {
	e.t.Helper()
	ctx, t := context.Background(), e.root()
	if change != nil {
		change(t)
	}
	var pages int64
	for {
		out := (&PageStage{D: e.Deps}).Run(ctx, t)
		pages += out.Counters["pages_fetched"]
		if out.Result == Done {
			e.run(out.FollowUps...)
			break
		}
		if out.Result != Continue {
			e.t.Fatalf("%s: %+v", when, out)
		}
		t = out.Next
	}
	posts, err := e.Jobs.Posts(ctx, t.JobId)
	if err != nil {
		e.t.Fatal(err)
	}
	byID := map[int64]jobs.PostState{}
	for _, p := range posts {
		byID[p.PostID] = p
	}
	return byID, pages
}

// Between two looks back a check ends at the posts it knows. It finds new
// posts all the same, and leaves the rest to the next look back: new
// comments, and posts that are missing.
func TestChecksBetweenLooksBack(t *testing.T) {
	e := newLookEnv(t, 12*time.Hour)
	for _, p := range e.page.Posts {
		p.Pinned = false // one more in the first answer
	}
	known := e.posts[0]
	if err := e.fb.World.AddComments(known.ID, 2); err != nil {
		t.Fatal(err)
	}
	pending := func(when string, got map[int64]jobs.PostState, post int64, want bool) {
		t.Helper()
		if p, ok := got[post]; !ok || (p.State == jobs.PostPending) != want {
			t.Errorf("%s: the post is %+v (seen %v), to be read %v", when, p, ok, want)
		}
	}

	// No look back is on record: this check is one.
	got, all := e.check("first check", nil)
	pending("first check", got, known.ID, true)
	if all < 2 {
		t.Fatalf("a look back took %d answers: the page is too short for the test", all)
	}
	e.wasRead(known.ID, got[known.ID].Reported)

	// Three hours later: a new post, new comments on a known one, and a post
	// of the last days deleted.
	e.now = e.now.Add(3 * time.Hour)
	restore := e.remove(2)
	defer restore()
	fresh, err := e.fb.World.AddPost(e.page.ID, "new", e.now.Add(-20*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []int64{fresh.ID, known.ID} {
		if err := e.fb.World.AddComments(p, 1); err != nil {
			t.Fatal(err)
		}
	}
	got, pages := e.check("short check", nil)
	if pages != 1 {
		t.Errorf("a check between took %d answers, want 1", pages)
	}
	pending("short check", got, fresh.ID, true)
	pending("short check", got, known.ID, false)
	e.want("a check between", "noted")
	e.wasRead(fresh.ID, got[fresh.ID].Reported)

	// More new posts than one answer holds: it goes on until it knows them.
	e.now = e.now.Add(3 * time.Hour)
	var more []*fakefb.Post
	for i := range 4 {
		p, err := e.fb.World.AddPost(e.page.ID, "new", e.now.Add(-time.Duration(60-i)*time.Minute))
		if err == nil {
			err = e.fb.World.AddComments(p.ID, 1)
		}
		if err != nil {
			t.Fatal(err)
		}
		more = append(more, p)
	}
	got, pages = e.check("several new posts", nil)
	if pages != 2 {
		t.Errorf("4 new posts took %d answers, want 2", pages)
	}
	for _, p := range more {
		pending("several new posts", got, p.ID, true)
		e.wasRead(p.ID, got[p.ID].Reported)
	}

	// What looks back all the same: a watched page's check, and a client's.
	for name, change := range map[string]func(*taskv1.Task){
		"hot page":  func(t *taskv1.Task) { t.Hot = true },
		"on demand": func(t *taskv1.Task) { t.Lane = taskv1.Lane_LANE_P0 },
	} {
		if got, pages := e.check(name, change); pages <= 2 || got[known.ID].State != jobs.PostPending && name == "on demand" {
			t.Errorf("%s: %d answers, the known post %+v", name, pages, got[known.ID])
		}
	}
}

// The next look back comes when the last one is full_look_every old, or
// nearly: checks don't come on the minute.
func TestLooksBackTwiceADay(t *testing.T) {
	e := newLookEnv(t, 12*time.Hour)
	known := e.posts[0]
	e.check("first check", nil)
	restore := e.remove(2)
	defer restore()
	if err := e.fb.World.AddComments(known.ID, 2); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		e.now = e.now.Add(3 * time.Hour)
		when := fmt.Sprintf("check %d", i+1)
		if got, pages := e.check(when, nil); pages != 1 || got[known.ID].State != jobs.PostSkipped {
			t.Errorf("%s: %d answers, %+v", when, pages, got[known.ID])
		}
	}
	e.want("before the look back", "noted")
	e.now = e.now.Add(3*time.Hour - 5*time.Minute)
	if got, pages := e.check("the look back", nil); pages < 2 || got[known.ID].State != jobs.PostPending {
		t.Errorf("the look back: %d answers, %+v", pages, got[known.ID])
	}
	if got := append(e.is("noted"), e.is("gone")...); len(got) != 1 || got[0] != 2 {
		t.Errorf("the look back: missing or gone %v, want [2]", got)
	}

	// Off, every check looks back.
	e.Cfg.Crawler.FullLookEvery = 0
	e.now = e.now.Add(3 * time.Hour)
	if _, pages := e.check("off", nil); pages < 2 {
		t.Errorf("off: %d answers", pages)
	}
}

// A whole re-reading asks for a reply thread only when it has grown, and
// takes note of one that shrank. An on-demand one asks for all.
func TestWholeReadingLeavesUnchangedThreadsOut(t *testing.T) {
	d, _ := workerDeps(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	d.Cfg = cfg
	for id, replies := range map[int64]int64{1: 5, 2: 5, 3: 5} {
		if err := d.Ckpt.SetThread(ctx, id, replies); err != nil {
			t.Fatal(err)
		}
	}
	refs := []parse.ThreadRef{{CommentID: 1, ReplyCount: 5, FeedbackID: "a"}, {CommentID: 2, ReplyCount: 6, FeedbackID: "b"},
		{CommentID: 3, ReplyCount: 4, FeedbackID: "c"}, {CommentID: 4, ReplyCount: 1, FeedbackID: "d"}}
	asked := func(lane taskv1.Lane, refs []parse.ThreadRef) (ids []int64) {
		page := task.NewPage("j", lane, recrawl, "v:x", 9, "", &taskv1.Limits{IncludeComments: true, IncludeReplies: true})
		tasks, _ := threadTasks(ctx, d, task.NewPost(page, recrawl, &taskv1.PostScope{PostId: 7}), refs, 7, 9, timestamppb.Now())
		for _, tt := range tasks {
			ids = append(ids, tt.GetThread().CommentId)
		}
		return ids
	}
	want := func(when string, got []int64, want ...int64) {
		t.Helper()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: threads %v, want %v", when, got, want)
		}
	}
	want("off", asked(taskv1.Lane_LANE_P1, refs), 1, 2, 3, 4)
	d.Cfg.Crawler.SkipReadThreads = true
	want("on demand", asked(taskv1.Lane_LANE_P0, refs), 1, 2, 3, 4)
	want("on", asked(taskv1.Lane_LANE_P1, refs), 2, 4)
	want("one more in the thread that shrank", asked(taskv1.Lane_LANE_P2, []parse.ThreadRef{{CommentID: 3, ReplyCount: 5, FeedbackID: "c"}}), 3)
}

// A post that still waits to be read gets the count of every check that sees
// it, also of one that doesn't look back.
func TestShortLookLeavesItsCountWithTheWaitingTask(t *testing.T) {
	e := newLookEnv(t, 12*time.Hour)
	e.Cfg.Crawler.JoinQueuedPosts = true
	ctx, known := context.Background(), e.posts[0]
	waits := func() int64 {
		t.Helper()
		w, ok, err := e.Jobs.WaitingFor(ctx, known.ID)
		if err != nil || !ok {
			t.Fatalf("no task waits for the post: %v", err)
		}
		return w.Count
	}
	if err := e.fb.World.AddComments(known.ID, 1); err != nil {
		t.Fatal(err)
	}
	e.check("the look back", nil)
	had := waits()
	if err := e.fb.World.AddComments(known.ID, 2); err != nil {
		t.Fatal(err)
	}
	e.now = e.now.Add(3 * time.Hour)
	if got, pages := e.check("short look", nil); pages != 1 || got[known.ID].State != jobs.PostSkipped {
		t.Errorf("%d answers, %+v", pages, got[known.ID])
	}
	if n := waits(); n != had+2 {
		t.Errorf("the waiting task has count %d, want %d", n, had+2)
	}
}

// Comments that came while a post waited are read with the rest, and its
// count learns of them only at the next look back. They aren't growth then;
// a reply to an old comment still is, and has the post read whole.
func TestCommentsThatCameWhileThePostWaited(t *testing.T) {
	for every, whole := range map[time.Duration]int{12 * time.Hour: 0, 0: 1} {
		t.Run(every.String(), func(t *testing.T) {
			env := fbtest.New(t, fbtest.Options{Spec: fakefb.Spec{Seed: 5, Pages: 1, PostsPerPage: 2, MaxComments: 20}})
			d, _ := stageOn(t, env)
			d.Cfg.Crawler.FullLookEvery = every
			d.Cfg.Crawler.JoinQueuedPosts, d.Cfg.Crawler.OneReadingPerPost = false, false
			ctx, now, page := context.Background(), time.Now(), env.World.Pages()[0]
			var post *fakefb.Post
			for _, p := range page.Posts {
				if len(p.Comments) > 0 {
					post = p
				}
			}
			if post == nil {
				t.Fatal("no post has comments")
			}
			count, newest := int64(len(post.Comments)), now.Add(-5*time.Hour)
			for _, c := range post.Comments {
				c.CreatedAt = newest
			}
			if err := d.Ckpt.SetPost(ctx, post.ID, checkpoint.PostCache{Reported: count, NewestComment: newest.Unix(),
				ThreadsComplete: true, ReadAt: newest.Unix(), FullAt: newest.Unix()}); err != nil {
				t.Fatal(err)
			}
			add := func(n int, ago time.Duration) {
				t.Helper()
				had := len(post.Comments)
				if err := env.World.AddComments(post.ID, n); err != nil {
					t.Fatal(err)
				}
				for _, c := range post.Comments[had:] {
					c.CreatedAt = now.Add(-ago)
				}
			}
			// look is a check that looks back and sees n comments; the post is
			// read after meanwhile. It returns how many whole readings that
			// asked for.
			looks := 0
			look := func(n int64, ago time.Duration, meanwhile func()) int {
				t.Helper()
				looks++
				root := task.NewPage(fmt.Sprintf("look-%d", looks), taskv1.Lane_LANE_P1, incremental, "v:"+page.Vanity, page.ID, "",
					&taskv1.Limits{IncludeComments: true})
				child, state := (&PageStage{D: d}).commentsTask(ctx, root, incremental, &fbv1.Post{PostId: post.ID, PageId: page.ID,
					CreatedAt: timestamppb.New(post.CreatedAt), FeedbackId: parse.FeedbackID(post.ID), CommentCount: &n}, false)
				if child == nil || child.Mode != incremental {
					t.Fatalf("look %d doesn't ask for what is new: %v %s", looks, child, state)
				}
				child.EnqueuedAt = timestamppb.New(now.Add(-ago))
				meanwhile()
				out := (&PostStage{D: d}).Run(ctx, child)
				if out.Result != Done {
					t.Fatalf("look %d: %+v", looks, out)
				}
				return len(out.FollowUps)
			}
			add(2, 4*time.Hour)
			if n := look(count+2, 3*time.Hour, func() { add(3, 2*time.Hour) }); n != 0 {
				t.Errorf("all new comments found, and %d whole readings asked for", n)
			}
			add(1, time.Hour)
			if n := look(count+6, 30*time.Minute, func() {}); n != whole {
				t.Errorf("comments already read taken for growth: %d whole readings, want %d", n, whole)
			}
			if n := look(count+7, 20*time.Minute, func() {}); n != 1 {
				t.Errorf("a reply nobody found: %d whole readings, want 1", n)
			}
			if every == 0 {
				return
			}
			// A second reply, while two comments come after the count.
			if n := look(count+8, 10*time.Minute, func() { add(2, 5*time.Minute) }); n != 1 {
				t.Errorf("a reply hidden by comments that came later: %d whole readings, want 1", n)
			}
			// A refresh, after a check that only stored a count with one more
			// comment and one more reply.
			pc, _ := d.Ckpt.GetPost(ctx, post.ID)
			n := pc.Reported + pc.Late + 2
			add(1, 2*time.Minute)
			root := task.NewPage("refresh", taskv1.Lane_LANE_P1, incremental, "v:"+page.Vanity, page.ID, "", &taskv1.Limits{IncludeComments: true})
			out := (&PostStage{D: d}).Run(ctx, task.NewPost(root, incremental, &taskv1.PostScope{PostId: post.ID, PageId: page.ID,
				PostCreatedAt: timestamppb.New(post.CreatedAt), FeedbackId: parse.FeedbackID(post.ID), ReportedCommentCount: n, CommentsSeen: n,
				CommentsWatermark: timestamppb.New(time.Unix(pc.NewestComment, 0))}))
			if out.Result != Done || len(out.FollowUps) != 1 {
				t.Errorf("a reply that only a stored count tells of: %+v, want 1 whole reading", out)
			}
		})
	}
}
