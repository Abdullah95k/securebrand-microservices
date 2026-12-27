package jobs

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
)

// Waiting is the scheduled comments task of a post that waits for its turn.
// While it does, the post is not queued again (crawler.join_queued_posts):
// whoever asks for its comments meanwhile leaves the count they saw with it.
type Waiting struct {
	Job, Task string
	Full      bool      // reads the post whole, not only what is new
	First     bool      // waits in the line read before the lane's (crawler.new_posts)
	Count     int64     // the highest comment count it was asked to account for
	At        time.Time // when it was last asked for
}

// WaitingTask is the note of t, a post's comments task, queued now.
func WaitingTask(t *taskv1.Task, c config.NewPosts, now time.Time) Waiting {
	return Waiting{Job: t.JobId, Task: t.TaskId, Full: t.Mode != fbv1.CrawlMode_CRAWL_MODE_INCREMENTAL,
		First: task.GoesFirst(t, c, now), Count: t.GetPost().GetReportedCommentCount(), At: t.EnqueuedAt.AsTime()}
}

func waitingKey(post int64) string { return "jobs:waiting:" + strconv.FormatInt(post, 10) }

func (w Waiting) fields() []any {
	return []any{"job", w.Job, "task", w.Task, "full", flag(w.Full), "first", flag(w.First),
		"count", w.Count, "at", w.At.UnixMilli()}
}

func flag(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

func waitingFrom(m map[string]string) (Waiting, bool) {
	if m["task"] == "" {
		return Waiting{}, false
	}
	w := Waiting{Job: m["job"], Task: m["task"], Full: m["full"] == "1", First: m["first"] == "1"}
	w.Count, _ = strconv.ParseInt(m["count"], 10, 64)
	at, _ := strconv.ParseInt(m["at"], 10, 64)
	w.At = time.UnixMilli(at)
	return w, true
}

// joinScript leaves a count with the task that waits, if it still does.
var joinScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'task') ~= ARGV[1] then return 0 end
if tonumber(ARGV[2]) > tonumber(redis.call('HGET', KEYS[1], 'count') or '0') then
  redis.call('HSET', KEYS[1], 'count', ARGV[2])
end
redis.call('HSET', KEYS[1], 'at', ARGV[3])
return 1
`)

var setWaitingScript = redis.NewScript(`
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], unpack(ARGV, 2))
redis.call('PEXPIRE', KEYS[1], ARGV[1])
return 1
`)

// takeScript removes the note of a task whose read begins, and returns it.
var takeScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'task') ~= ARGV[1] then return {} end
local w = redis.call('HGETALL', KEYS[1])
redis.call('DEL', KEYS[1])
return w
`)

// backScript notes again a task whose read did not begin after all, unless
// another task waits for the post now. One still noted keeps what it was
// asked for; only its line may have changed.
var backScript = redis.NewScript(`
local task = redis.call('HGET', KEYS[1], 'task')
if task == ARGV[2] then return redis.call('HSET', KEYS[1], 'first', ARGV[3]) end
if task then return 0 end
redis.call('HSET', KEYS[1], unpack(ARGV, 4))
redis.call('PEXPIRE', KEYS[1], ARGV[1])
return 1
`)

// JoinWaiting leaves w's count with the task that already waits to read the
// post, and returns that task's job; or, when none does that would bring what
// w brings, notes w as the one that waits and returns "": the caller queues
// it. A task waits only while its job still counts on it: one that ended,
// failed or was cancelled holds nothing up, however it ended. One that reads
// only what is new doesn't stand for one that reads the post whole, nor one
// in its lane's line for one that goes first.
func (t *Tracker) JoinWaiting(ctx context.Context, post int64, w Waiting) (job string, err error) {
	cur, ok, err := t.WaitingFor(ctx, post)
	if err != nil {
		return "", err
	}
	if ok && cur.Task != w.Task && (cur.Full || !w.Full) && (cur.First || !w.First) {
		open, err := t.open(ctx, cur.Job, cur.Task)
		if err != nil {
			return "", err
		}
		if open {
			n, err := joinScript.Run(ctx, t.r, []string{waitingKey(post)}, cur.Task, w.Count, w.At.UnixMilli()).Int()
			if err != nil {
				return "", err
			}
			if n == 1 {
				return cur.Job, nil
			}
		}
	}
	return "", setWaitingScript.Run(ctx, t.r, []string{waitingKey(post)}, append([]any{ttl.Milliseconds()}, w.fields()...)...).Err()
}

// open reports whether job still counts on task: spawned, not done, and the
// job not cancelled.
func (t *Tracker) open(ctx context.Context, job, task string) (bool, error) {
	pipe := t.r.Pipeline()
	spawned := pipe.SIsMember(ctx, key(job, "spawned"), task)
	done := pipe.SIsMember(ctx, key(job, "done"), task)
	cancelled := pipe.Exists(ctx, key(job, "cancel"))
	if _, err := pipe.Exec(ctx); err != nil {
		return false, err
	}
	return spawned.Val() && !done.Val() && cancelled.Val() == 0, nil
}

// WaitingFor returns the task noted as waiting to read the post's comments.
func (t *Tracker) WaitingFor(ctx context.Context, post int64) (Waiting, bool, error) {
	m, err := t.r.HGetAll(ctx, waitingKey(post)).Result()
	if err != nil {
		return Waiting{}, false, err
	}
	w, ok := waitingFrom(m)
	return w, ok, nil
}

// TakeWaiting removes the note of task as its read begins: what is asked for
// from now on needs a task of its own. It returns what was left with it; ok
// is false when task wasn't noted.
func (t *Tracker) TakeWaiting(ctx context.Context, post int64, task string) (w Waiting, ok bool, err error) {
	vs, err := takeScript.Run(ctx, t.r, []string{waitingKey(post)}, task).StringSlice()
	if err != nil {
		return Waiting{}, false, err
	}
	m := make(map[string]string, len(vs)/2)
	for i := 0; i+1 < len(vs); i += 2 {
		m[vs[i]] = vs[i+1]
	}
	w, ok = waitingFrom(m)
	return w, ok, nil
}

// WaitAgain notes w, whose read didn't begin, as waiting once more.
func (t *Tracker) WaitAgain(ctx context.Context, post int64, w Waiting) error {
	args := append([]any{ttl.Milliseconds(), w.Task, flag(w.First)}, w.fields()...)
	return backScript.Run(ctx, t.r, []string{waitingKey(post)}, args...).Err()
}
