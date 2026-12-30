package jobs

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
)

// Reading is the reading of a post's comments that is under way: from its
// first request until it ends, through all its segments and the waits between
// them (crawler.one_reading_per_post). A task that would bring no more, and no
// sooner, leaves the post to it.
type Reading struct {
	Job, Lineage string
	Task         string // the segment that reads now, or waits for its turn
	Full         bool   // reads the post whole, not only what is new
	Replies      bool   // and the replies
	Line         int    // the line it waits in between segments: the higher, the sooner read
	Seq          uint32 // its segment
	Begun        bool   // it has read something
}

// The lines a post's tasks wait in, the last read first.
const (
	lineP2 = iota
	lineP1
	lineNew // before the rest of p1 (crawler.new_posts)
	lineP0
)

// ReadingOf is the reading that t, a post's comments task, belongs to.
func ReadingOf(t *taskv1.Task, c config.NewPosts, now time.Time) Reading {
	r := Reading{Job: t.JobId, Lineage: t.LineageId, Task: t.TaskId, Full: t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL,
		Replies: t.Limits.GetIncludeReplies(), Line: lineP1, Seq: t.Seq, Begun: t.Seq > 0 || t.Cursor != ""}
	switch {
	case t.Lane == taskv1.Lane_LANE_P0:
		r.Line = lineP0
	case t.Lane == taskv1.Lane_LANE_P2:
		r.Line = lineP2
	case task.GoesFirst(t, c, now):
		r.Line = lineNew
	}
	return r
}

// covers reports whether r brings all that o would, as soon.
func (r Reading) covers(o Reading) bool {
	return (r.Full || !o.Full) && (r.Replies || !o.Replies) && r.Line >= o.Line
}

// leavesTo reports whether r has nothing to add to cur, the reading under way.
// Of two alike the one that is further goes on. A reading of what is new that
// has begun leaves only to a whole one: it has stored the newest comments, and
// the older ones it was still to read would be missed.
func (r Reading) leavesTo(cur Reading) bool {
	switch {
	case r.Lineage == cur.Lineage || !cur.covers(r):
		return false
	case r.Begun && !cur.Full:
		return false
	}
	return !r.covers(cur) || r.Seq <= cur.Seq
}

func readingKey(post int64) string { return "jobs:reading:" + strconv.FormatInt(post, 10) }

// firstLinesKeep is how long a reading in one of the lines read first counts
// as under way without a turn: their topics keep a task for a day, so one that
// had none for so long is lost. In the other lines a task may wait as long as
// its job lives, and ends with it.
const firstLinesKeep = 24 * time.Hour

func (r Reading) keep() time.Duration {
	if r.Line >= lineNew {
		return firstLinesKeep
	}
	return ttl
}

func (r Reading) fields() []any {
	return []any{"job", r.Job, "lineage", r.Lineage, "task", r.Task, "full", flag(r.Full), "replies", flag(r.Replies),
		"line", r.Line, "seq", r.Seq}
}

// ReadBy returns the reading under way that r leaves the post to, if there is
// one. A reading is under way only while its job still counts on it: one that
// ended, failed or was cancelled holds nothing up, however it ended.
func (t *Tracker) ReadBy(ctx context.Context, post int64, r Reading) (cur Reading, leave bool, err error) {
	cur, ok, err := t.ReadingUnderWay(ctx, post)
	return cur, ok && r.leavesTo(cur), err
}

// ReadingUnderWay returns the reading of the post's comments under way.
func (t *Tracker) ReadingUnderWay(ctx context.Context, post int64) (r Reading, ok bool, err error) {
	m, err := t.r.HGetAll(ctx, readingKey(post)).Result()
	if err != nil || m["task"] == "" {
		return Reading{}, false, err
	}
	r = Reading{Job: m["job"], Lineage: m["lineage"], Task: m["task"], Full: m["full"] == "1", Replies: m["replies"] == "1", Begun: true}
	r.Line, _ = strconv.Atoi(m["line"])
	seq, _ := strconv.ParseUint(m["seq"], 10, 32)
	r.Seq = uint32(seq)
	ok, err = t.open(ctx, r.Job, r.Task)
	return r, ok, err
}

// StartReading notes r, whose segment is about to read, as the reading under
// way, unless it leaves the post to another (as ReadBy). The one it takes the
// post from ends at its next turn. Two that each bring something the other
// doesn't go on side by side, and the note stays with the first. The caller
// holds the post's lease.
func (t *Tracker) StartReading(ctx context.Context, post int64, r Reading) (cur Reading, leave bool, err error) {
	cur, ok, err := t.ReadingUnderWay(ctx, post)
	switch {
	case err != nil:
		return Reading{}, false, err
	case ok && r.leavesTo(cur):
		return cur, true, nil
	case ok && r.Lineage != cur.Lineage && !r.covers(cur):
		return Reading{}, false, nil
	}
	pipe := t.r.TxPipeline()
	pipe.HSet(ctx, readingKey(post), r.fields()...)
	pipe.PExpire(ctx, readingKey(post), r.keep())
	_, err = pipe.Exec(ctx)
	return Reading{}, false, err
}

// goOnScript names the reading's next segment, if the note is still its own.
var goOnScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'lineage') ~= ARGV[1] then return 0 end
redis.call('HSET', KEYS[1], unpack(ARGV, 3))
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
`)

// ReadingGoesOn notes r, the next segment of the reading under way.
func (t *Tracker) ReadingGoesOn(ctx context.Context, post int64, r Reading) error {
	args := append([]any{r.Lineage, r.keep().Milliseconds()}, r.fields()...)
	return goOnScript.Run(ctx, t.r, []string{readingKey(post)}, args...).Err()
}

var endReadingScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'lineage') == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
`)

// EndReading removes the note of a reading that ended.
func (t *Tracker) EndReading(ctx context.Context, post int64, lineage string) error {
	return endReadingScript.Run(ctx, t.r, []string{readingKey(post)}, lineage).Err()
}

// LeavePost records that job leaves the post to the reading of another job,
// which tells how the post was read: job tells nothing. An earlier reading of
// the post in job that ended stands, unless this one had begun to replace it.
func (t *Tracker) LeavePost(ctx context.Context, job string, post int64, begun bool) error {
	f := strconv.FormatInt(post, 10)
	if !begun {
		v, err := t.r.HGet(ctx, key(job, "posts"), f).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return err
		}
		switch v[strings.LastIndexByte(v, '|')+1:] {
		case PostComplete, PostCapped, PostTruncated:
			return nil
		}
	}
	if err := t.r.HDel(ctx, key(job, "reads"), f).Err(); err != nil {
		return err
	}
	return t.UpdatePostState(ctx, job, post, PostSkipped)
}
