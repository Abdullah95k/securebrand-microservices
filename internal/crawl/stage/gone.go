package stage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/graphql"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Posts that disappear (D-168, crawler.gone_posts). A stored post that can't
// be read any more is reported unavailable, and everything collected about it
// stays. Deleted, hidden and limited to some visitors look alike logged out,
// so nothing says which it was.
//
// Facebook's word for it is a null in the place of the post, in an answer
// without errors, to the request that reads the post's comments. It takes
// that and a sign from another reading before it:
//
//   - the post is missing from a stretch of its page's timeline that a check
//     read to the end (timelineEnd). The check then asks for each such post
//     (missing);
//   - or a reading of its comments got the null (readGone). The page's next
//     check asks again, askAgain later at the least.
//
// A null counts only from a session that is given comments (proven), and for a
// post that Facebook gave comments of before or that is missing from the
// timeline: a session Facebook limits, a query it changed, or a kind of post
// without comments must not look like posts that are gone.
//
// One post found gone, or back, has its neighbours in time asked, on both
// sides until othersStop in a row are otherwise: so an account's mass
// deletion comes through whole however old the posts, and so does its end.
const (
	askAgain  = 30 * time.Minute
	provenFor = 15 * time.Minute // under askAgain: nobody proven before a change at Facebook confirms what it caused
	// thereFor is how long a post that Facebook says is there isn't asked for
	// again, though the timeline leaves it out.
	thereFor   = 24 * time.Hour
	othersStop = 3
	// missingTries bounds a check's tries; the page's next one goes on.
	missingTries = 3
	// timelineLag leaves out posts newer than this when the scan began: it
	// may have missed them.
	timelineLag = 10 * time.Minute
)

// heldPost is a stored post and what is known about its being there
// (post_index).
type heldPost struct {
	id, page             int64
	created              time.Time
	missing, asked, gone *time.Time
	feedback, permalink  string
	read                 bool // some of its comments are stored
	marked               bool // stored as unavailable
}

// answered reports whether Facebook said of h not long ago what is known of
// it, so that a walk past it needn't ask.
func (h heldPost) answered(now time.Time) bool {
	switch {
	case h.asked == nil:
		return false
	case h.gone != nil:
		return now.Sub(*h.asked) < askAgain
	}
	return h.missing == nil && now.Sub(*h.asked) < thereFor
}

const heldComments = `EXISTS (SELECT 1 FROM comments c WHERE c.post_created_at = i.post_created_at AND c.post_id = i.post_id)`

// heldPost returns the first stored post that where picks. One stored without
// Facebook's own id for its comments can't be asked for.
func (d *Deps) heldPost(ctx context.Context, where string, args ...any) (h heldPost, ok bool, err error) {
	err = d.DB.QueryRow(ctx, `SELECT i.post_id, i.page_id, i.post_created_at, i.missing_since, i.missing_asked_at, i.gone_at,
			p.feedback_id, coalesce(p.permalink, ''), `+heldComments+`, p.status = 'unavailable'
		FROM post_index i JOIN posts p ON p.post_created_at = i.post_created_at AND p.post_id = i.post_id
		WHERE p.feedback_id IS NOT NULL AND `+where+` LIMIT 1`, args...).
		Scan(&h.id, &h.page, &h.created, &h.missing, &h.asked, &h.gone, &h.feedback, &h.permalink, &h.read, &h.marked)
	if errors.Is(err, pgx.ErrNoRows) {
		return h, false, nil
	}
	return h, err == nil, err
}

// dueMissing returns the newest of a page's missing posts to ask for now.
func (d *Deps) dueMissing(ctx context.Context, page int64) (heldPost, bool, error) {
	return d.heldPost(ctx, `i.page_id = $1 AND i.missing_since IS NOT NULL AND i.gone_at IS NULL
		AND (i.missing_asked_at IS NULL OR i.missing_asked_at <= $2) ORDER BY i.post_created_at DESC, i.post_id DESC`,
		page, d.now().Add(-askAgain))
}

// neighbour returns the next older or newer post of h's page: one not known
// to be gone (gone true), or one that is.
func (d *Deps) neighbour(ctx context.Context, h heldPost, older, gone bool) (heldPost, bool, error) {
	cmp, dir := ">", "ASC"
	if older {
		cmp, dir = "<", "DESC"
	}
	return d.heldPost(ctx, `i.page_id = $1 AND (i.post_created_at, i.post_id) `+cmp+` ($2, $3) AND (i.gone_at IS NULL) = $4
		AND (i.missing_since IS NOT NULL OR `+heldComments+`) ORDER BY i.post_created_at `+dir+`, i.post_id `+dir,
		h.page, h.created, h.id, gone)
}

func (d *Deps) asksMissing() bool { return d.Cfg.Crawler.GonePosts && d.DB != nil }

// saw notes a page of a timeline scan for timelineEnd.
func (d *Deps) saw(ctx context.Context, t *taskv1.Task, asked time.Time, posts []parse.PostBundle) error {
	if !d.asksMissing() {
		return nil
	}
	ids := make([]int64, len(posts))
	for i, pb := range posts {
		ids[i] = pb.Post.PostId
	}
	return d.Ckpt.Saw(ctx, t.LineageId, asked, ids)
}

// timelineEnd compares what a timeline scan gave with the page's stored
// posts, and returns the task that asks after the missing ones, if any wait
// for it. whole: a check read every post created since from. The scan doesn't
// depend on it.
func (d *Deps) timelineEnd(ctx context.Context, t *taskv1.Task, page int64, from time.Time, whole bool) []*taskv1.Task {
	if !d.asksMissing() || page == 0 {
		return nil
	}
	next, err := d.compare(ctx, t, page, from, whole && t.Lane == taskv1.Lane_LANE_P1)
	if err != nil {
		slog.Warn("page: its missing posts were not looked for", "job", t.JobId, "err", err)
	}
	return next
}

func (d *Deps) compare(ctx context.Context, t *taskv1.Task, page int64, from time.Time, whole bool) ([]*taskv1.Task, error) {
	began, seen, err := d.Ckpt.Seen(ctx, t.LineageId)
	if err != nil || began.IsZero() {
		return nil, err
	}
	// What it saw is there. It doesn't publish every post it sees.
	rows, err := d.DB.Query(ctx, `SELECT i.post_id, i.page_id, i.post_created_at FROM post_index i
		JOIN posts p ON p.post_created_at = i.post_created_at AND p.post_id = i.post_id
		WHERE i.post_id = ANY($1) AND i.missing_since IS NOT NULL AND (i.gone_at IS NOT NULL OR p.status = 'unavailable')`, seen)
	if err != nil {
		return nil, err
	}
	var h heldPost
	var returned []heldPost
	if _, err := pgx.ForEachRow(rows, []any{&h.id, &h.page, &h.created}, func() error {
		returned = append(returned, h)
		return nil
	}); err != nil {
		return nil, err
	}
	var back int64
	for _, h := range returned {
		if err := d.postStatus(ctx, emit.Source{JobID: t.JobId, Query: "timeline", Mode: t.Mode}, h, fbv1.PostStatus_POST_STATUS_VISIBLE, began); err != nil {
			return nil, err
		}
		back = h.id
		metrics.GonePosts.WithLabelValues("back").Inc()
	}
	if _, err := d.DB.Exec(ctx, `UPDATE post_index SET missing_since = NULL, missing_asked_at = NULL, gone_at = NULL
		WHERE post_id = ANY($1) AND missing_since IS NOT NULL`, seen); err != nil {
		return nil, err
	}
	now := d.now()
	if whole {
		tag, err := d.DB.Exec(ctx, `UPDATE post_index i SET missing_since = $2, missing_asked_at = NULL
			WHERE page_id = $1 AND post_created_at >= $3 AND post_created_at < $4 AND missing_since IS NULL
			  AND (missing_asked_at IS NULL OR missing_asked_at < $5) AND NOT post_id = ANY($6)`,
			page, now, from, began.Add(-timelineLag), now.Add(-thereFor), seen)
		if err != nil {
			return nil, err
		}
		metrics.GonePosts.WithLabelValues("missing").Add(float64(tag.RowsAffected()))
	}
	if t.Lane != taskv1.Lane_LANE_P1 {
		return nil, nil
	}
	if back == 0 {
		if _, due, err := d.dueMissing(ctx, page); err != nil || !due {
			return nil, err
		}
	}
	return []*taskv1.Task{task.NewMissing(t, page, back)}, nil
}

// pageGone is timelineEnd for a page that Facebook says isn't there: none of
// its posts of the stretch that a check reads is.
func (d *Deps) pageGone(ctx context.Context, t *taskv1.Task, page int64) []*taskv1.Task {
	now := d.now()
	if t.Seq != 0 {
		return nil
	}
	if err := d.saw(ctx, t, now, nil); err != nil {
		slog.Warn("page: its missing posts were not looked for", "job", t.JobId, "err", err)
		return nil
	}
	return d.timelineEnd(ctx, t, page, now.Add(-refreshHorizon), true)
}

// postGone reports a post unavailable since it was first missing.
func (d *Deps) postGone(ctx context.Context, src emit.Source, h *heldPost) error {
	now := d.now()
	if h.missing == nil {
		h.missing = &now
	}
	if err := d.postStatus(ctx, src, *h, fbv1.PostStatus_POST_STATUS_UNAVAILABLE, *h.missing); err != nil {
		return err
	}
	if _, err := d.DB.Exec(ctx, `UPDATE post_index SET missing_since = $2, missing_asked_at = $3, gone_at = $3 WHERE post_id = $1`,
		h.id, *h.missing, now); err != nil {
		return err
	}
	if !h.marked {
		metrics.GonePosts.WithLabelValues("gone").Inc()
	}
	h.gone, h.marked = &now, true
	return nil
}

// reopen has a post that is gone asked for once more at its page's next
// check, and its neighbours from it on.
func (d *Deps) reopen(ctx context.Context, post int64) error {
	_, err := d.DB.Exec(ctx, `UPDATE post_index SET gone_at = NULL, missing_asked_at = NULL WHERE post_id = $1 AND gone_at IS NOT NULL`, post)
	return err
}

// postThere records that Facebook gave the post, and reports it visible again
// when it was gone.
func (d *Deps) postThere(ctx context.Context, src emit.Source, h heldPost) error {
	now, event := d.now(), "there"
	if h.gone != nil || h.marked {
		if err := d.postStatus(ctx, src, h, fbv1.PostStatus_POST_STATUS_VISIBLE, now); err != nil {
			return err
		}
		event = "back"
	}
	if _, err := d.DB.Exec(ctx, `UPDATE post_index SET missing_since = NULL, missing_asked_at = $2, gone_at = NULL WHERE post_id = $1`,
		h.id, now); err != nil {
		return err
	}
	metrics.GonePosts.WithLabelValues(event).Inc()
	return nil
}

func (d *Deps) postStatus(ctx context.Context, src emit.Source, h heldPost, s fbv1.PostStatus, since time.Time) error {
	b := d.Producer.NewBatch()
	if err := d.Emit.PostStatus(ctx, b, src, &fbv1.Post{PostId: h.id, PageId: h.page, CreatedAt: timestamppb.New(h.created)}, s, since); err != nil {
		return err
	}
	return b.Wait(ctx)
}

// readGone takes in that a reading of a post's comments was told the post
// isn't there.
func (d *Deps) readGone(ctx context.Context, t *taskv1.Task, id *session.Identity, src emit.Source, c map[string]int64) error {
	sc := t.GetPost()
	if !d.asksMissing() {
		return nil
	}
	h, ok, err := d.heldPost(ctx, `i.post_id = $1`, sc.PostId)
	if err != nil || !ok || h.gone != nil && h.marked {
		return err // reported gone and not stored so: it is reported again
	}
	now := d.now()
	switch {
	case h.feedback != sc.FeedbackId, h.missing == nil && !h.read:
		metrics.GonePosts.WithLabelValues("unproven").Inc()
	case !d.proven(ctx, t, id, h.id, c):
	case h.missing == nil:
		if _, err := d.DB.Exec(ctx, `UPDATE post_index SET missing_since = $2, missing_asked_at = $2 WHERE post_id = $1`, h.id, now); err != nil {
			return err
		}
		metrics.GonePosts.WithLabelValues("noted").Inc()
	case h.asked == nil || now.Sub(*h.asked) >= askAgain:
		if err := d.postGone(ctx, src, &h); err != nil {
			return err
		}
		return d.askNeighbours(ctx, t, h)
	}
	return nil
}

// readThere takes in that a reading of a post's comments was answered.
func (d *Deps) readThere(ctx context.Context, t *taskv1.Task, src emit.Source) error {
	if !d.asksMissing() {
		return nil
	}
	h, ok, err := d.heldPost(ctx, `i.post_id = $1 AND i.missing_since IS NOT NULL`, t.GetPost().PostId)
	if err != nil || !ok {
		return err
	}
	if err := d.postThere(ctx, src, h); err != nil || h.gone == nil && !h.marked {
		return err
	}
	return d.askNeighbours(ctx, t, h)
}

// askNeighbours has h's neighbours asked: in t's job, or by the page's next
// check when somebody waits for the job or its line is long.
func (d *Deps) askNeighbours(ctx context.Context, t *taskv1.Task, h heldPost) error {
	if t.Lane != taskv1.Lane_LANE_P1 {
		return d.reopen(ctx, h.id)
	}
	return d.spawn(ctx, task.NewMissing(t, h.page, h.id))
}

// missing asks whether a page's missing posts are gone, and then their
// neighbours. What is left when it ends early is asked at the page's next
// check.
func (d *Deps) missing(ctx context.Context, t *taskv1.Task) Outcome {
	out := d.askMissing(ctx, t)
	if out.Result != Retry || out.Waiting || t.Attempt+1 < missingTries {
		return out
	}
	if from := t.GetMissing().FromPost; from != 0 {
		if err := d.reopen(ctx, from); err != nil {
			slog.Warn("post: where asking for missing posts stopped was not noted", "job", t.JobId, "err", err)
		}
	}
	return done(out.Counters)
}

func (d *Deps) askMissing(ctx context.Context, t *taskv1.Task) Outcome {
	sc, c := t.GetMissing(), map[string]int64{}
	if !d.asksMissing() {
		return done(c)
	}
	failed := func(err error) *Outcome {
		o := retry(t, "", "30s", "missing posts: "+err.Error(), c)
		return &o
	}
	// from is the post whose neighbours are next.
	from, walking, err := d.heldPost(ctx, `i.post_id = $1`, sc.FromPost)
	if err != nil {
		return *failed(err)
	}
	if !walking {
		if _, due, err := d.dueMissing(ctx, sc.PageId); err != nil {
			return *failed(err)
		} else if !due {
			return done(c)
		}
	}
	id, err := d.identity(ctx, "comments", t)
	if err != nil {
		return noIdentity(t, err, c)
	}
	defer d.giveBack(ctx, id)
	started, asked := time.Now(), 0
	if o := d.overtaken(ctx, t); o != nil {
		return *o
	}
	if pl, err := d.ensureBootstrapped(ctx, id, sc.PageId, t.Lane, c); err != nil {
		switch {
		case pl != nil:
			return classOutcome(t, pl.Class, pl.Reason, "", c)
		case errors.Is(err, session.ErrPaced):
			return pacedRetry(t, "", err, c)
		}
		return retry(t, "", "30s", "bootstrap: "+err.Error(), c)
	}
	q, _ := d.GQL.Registry.Get("comments")
	src := emit.Source{JobID: t.JobId, Query: "comments", DocID: q.DocID, ParserVersion: parse.CommentsVersion, Mode: t.Mode}

	// ask asks for one post, and records the answer.
	ask := func(h *heldPost) (gone bool, stop *Outcome) {
		if kafka.IsDraining(ctx) || asked >= d.Cfg.Crawler.YieldPages || time.Since(started) > d.Cfg.Crawler.YieldAfter {
			metrics.TaskYields.WithLabelValues("post").Inc()
			return false, &Outcome{Result: Continue, Next: task.Continuation(t, ""), Counters: c}
		}
		if o := d.overtaken(ctx, t); o != nil {
			return false, o
		}
		asked++
		gone, stop = d.isGone(ctx, t, id, *h, c)
		switch {
		case stop != nil:
		case !gone:
			err = d.postThere(ctx, src, *h)
			h.gone, h.marked = nil, false
		case h.gone == nil:
			c["posts_unavailable"]++
			err = d.postGone(ctx, src, h)
		default:
			_, err = d.DB.Exec(ctx, `UPDATE post_index SET missing_asked_at = $2 WHERE post_id = $1`, h.id, d.now())
		}
		if err != nil {
			return false, failed(err)
		}
		return gone, stop
	}

	for others := 0; ; {
		if walking {
			gone := from.gone != nil
			for _, older := range []bool{true, false} {
				at, others := from, 0
				for others < othersStop {
					n, ok, err := d.neighbour(ctx, at, older, gone)
					if err != nil {
						return *failed(err)
					}
					if !ok {
						break
					}
					at = n
					if n.answered(d.now()) {
						others++ // as it was
						continue
					}
					is, stop := ask(&n)
					if stop != nil {
						return *stop
					}
					if is != gone {
						others++
						continue
					}
					// A later segment or try goes on from here: the ones in
					// between are known by then.
					others, sc.FromPost = 0, n.id
				}
			}
			walking, sc.FromPost = false, 0
		}
		h, ok, err := d.dueMissing(ctx, sc.PageId)
		if err != nil {
			return *failed(err)
		}
		if !ok || others >= othersStop {
			return done(c) // the timeline leaves posts out: no more of them now
		}
		gone, stop := ask(&h)
		if stop != nil {
			return *stop
		}
		if gone {
			from, walking, sc.FromPost, others = h, true, h.id, 0
		} else {
			others++
		}
	}
}

// isGone asks Facebook whether h is gone. stop: there was no answer about it,
// or none that counts.
func (d *Deps) isGone(ctx context.Context, t *taskv1.Task, id *session.Identity, h heldPost, c map[string]int64) (gone bool, stop *Outcome) {
	null, stop := d.askPost(ctx, t, id, h, c)
	if stop == nil && null && !d.proven(ctx, t, id, h.id, c) {
		o := retry(t, "", "5m", "unproven: the session is given no comments", c)
		return false, &o
	}
	return null, stop
}

// proven reports whether id is given comments: it was lately, or it is now
// for the newest post but not said to be missing, on whatever page.
func (d *Deps) proven(ctx context.Context, t *taskv1.Task, id *session.Identity, not int64, c map[string]int64) bool {
	if id.GivesComments(provenFor) {
		return true
	}
	h, ok, err := d.heldPost(ctx, `i.missing_since IS NULL AND i.post_id <> $1 AND `+heldComments+` ORDER BY p.post_created_at DESC`, not)
	if err != nil {
		slog.Warn("post: no post to try a session with", "err", err)
	} else if ok {
		_, _ = d.askPost(ctx, t, id, h, c)
	}
	if id.GivesComments(provenFor) {
		return true
	}
	metrics.GonePosts.WithLabelValues("unproven").Inc()
	return false
}

// askPost asks Facebook for h's comments. null: it says h isn't there. stop:
// it didn't answer.
func (d *Deps) askPost(ctx context.Context, t *taskv1.Task, id *session.Identity, h heldPost, c map[string]int64) (null bool, stop *Outcome) {
	end := func(o Outcome) (bool, *Outcome) { return false, &o }
	resp, err := d.GQL.Do(ctx, id, graphql.Request{Query: "comments", Vars: map[string]any{"feedback_id": h.feedback}, PageID: h.page,
		Lane: topics.LaneName(t.Lane), Referer: h.permalink})
	c["requests"]++
	if err != nil {
		c["transport_errors"]++
		return end(retry(t, "", "30s", err.Error(), c))
	}
	c["wire_bytes"] += resp.BytesIn + resp.BytesOut
	if resp.Class != detect.OK {
		return end(classOutcome(t, resp.Class, resp.Reason, "", c))
	}
	res, rep := parse.Comments(resp.Parts, parse.CommentContext{PostID: h.id, PageID: h.page, PostCreatedAt: timestamppb.New(h.created),
		PageAuthorID: strconv.FormatInt(h.page, 10)})
	d.GQL.Parsed(resp, rep.OK())
	if !rep.OK() {
		metrics.ParseTotal.WithLabelValues("comments", "1", "drift").Inc()
		return end(classOutcome(t, detect.SchemaDrift, fmt.Sprint(rep.Missing), "", c))
	}
	metrics.ParseTotal.WithLabelValues("comments", "1", "ok").Inc()
	if len(res.Comments) > 0 {
		id.GaveComments()
	}
	return res.NodeNull, nil
}
