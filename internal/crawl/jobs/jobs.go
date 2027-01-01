// Package jobs keeps per-job task accounting in Redis so a job knows when
// every task it spawned has finished, regardless of retries, duplicates and
// redeliveries. Invariant: pending = |spawned| - |done|.
package jobs

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrNeverSpawned: Done for a task the job never spawned (a task produced
// outside job accounting, e.g. a DLQ replay of an old job).
var ErrNeverSpawned = errors.New("jobs: task was never spawned for the job")

// FinalizeSet holds job ids whose pending count reached zero.
const FinalizeSet = "jobs:finalize"

// postsReadKey holds the posts whose comments a task just read, for the
// scheduler to count (PostRead).
const postsReadKey = "jobs:postsread"

const ttl = 7 * 24 * time.Hour

// Post comment-collection states recorded per job.
const (
	PostPending   = "pending"
	PostComplete  = "complete"
	PostTruncated = "truncated"
	// PostCapped: read as far as the job's max_comments_per_post, or without
	// what crawler.less_important leaves out. It is stored as complete (the
	// job got what it asked for); only the coverage record tells it apart
	// (contract.coverage; off, it is PostComplete).
	PostCapped  = "capped"
	PostSkipped = "skipped" // unchanged since the last scrape, or no comments
	PostFailed  = "failed"
)

// TimelinesFinished counts a job's timeline scans that ended: a page job
// with one has found the page's posts, and only their comments may be left.
const TimelinesFinished = "timelines_finished"

func key(job, name string) string { return "{job:" + job + "}:" + name }

var spawnScript = redis.NewScript(`
local added = 0
for i = 3, #ARGV do
  if redis.call('SADD', KEYS[1], ARGV[i]) == 1 then
    added = added + 1
  end
end
if added > 0 then redis.call('INCRBY', KEYS[2], added) end
redis.call('PEXPIRE', KEYS[1], ARGV[1])
redis.call('PEXPIRE', KEYS[2], ARGV[1])
redis.call('SET', KEYS[3], ARGV[2], 'PX', ARGV[1])
return added
`)

var doneScript = redis.NewScript(`
if redis.call('SISMEMBER', KEYS[1], ARGV[3]) == 0 then
  return -1
end
local pending = tonumber(redis.call('GET', KEYS[3]) or '0')
if redis.call('SADD', KEYS[2], ARGV[3]) == 1 then
  pending = redis.call('DECR', KEYS[3])
  for i = 4, #ARGV, 2 do
    redis.call('HINCRBY', KEYS[4], ARGV[i], ARGV[i+1])
  end
end
redis.call('PEXPIRE', KEYS[2], ARGV[1])
redis.call('PEXPIRE', KEYS[3], ARGV[1])
redis.call('PEXPIRE', KEYS[4], ARGV[1])
redis.call('SET', KEYS[5], ARGV[2], 'PX', ARGV[1])
return pending
`)

// Tracker records spawns and completions.
type Tracker struct {
	r *redis.Client
}

func New(r *redis.Client) *Tracker { return &Tracker{r: r} }

// Spawn registers child task ids before they are produced.
func (t *Tracker) Spawn(ctx context.Context, job string, taskIDs ...string) error {
	if len(taskIDs) == 0 || job == "" {
		return nil
	}
	args := []any{ttl.Milliseconds(), time.Now().Unix()}
	for _, id := range taskIDs {
		args = append(args, id)
	}
	return spawnScript.Run(ctx, t.r, []string{key(job, "spawned"), key(job, "pending"), key(job, "last")}, args...).Err()
}

// Done marks a task finished and adds counters. When the job's pending count
// reaches zero the job is queued for finalisation.
func (t *Tracker) Done(ctx context.Context, job, taskID string, counters map[string]int64) (int64, error) {
	if job == "" {
		return 0, nil
	}
	args := []any{ttl.Milliseconds(), time.Now().Unix(), taskID}
	for k, v := range counters {
		args = append(args, k, v)
	}
	pending, err := doneScript.Run(ctx, t.r, []string{key(job, "spawned"), key(job, "done"), key(job, "pending"),
		key(job, "counters"), key(job, "last")}, args...).Int64()
	if err != nil {
		return 0, err
	}
	if pending == -1 {
		return 0, fmt.Errorf("%w: task %s, job %s", ErrNeverSpawned, taskID, job)
	}
	if pending == 0 {
		if err := t.r.SAdd(ctx, FinalizeSet, job).Err(); err != nil {
			return 0, err
		}
	}
	return pending, nil
}

// AddCounters adds to the job's counters outside of a task (the finalizer).
func (t *Tracker) AddCounters(ctx context.Context, job string, counters map[string]int64) error {
	k := key(job, "counters")
	pipe := t.r.TxPipeline()
	for n, v := range counters {
		pipe.HIncrBy(ctx, k, n, v)
	}
	pipe.PExpire(ctx, k, ttl)
	_, err := pipe.Exec(ctx)
	return err
}

var setPostScript = redis.NewScript(`
local cur = redis.call('HGET', KEYS[1], ARGV[1])
local v = ARGV[2] .. '|' .. ARGV[3]
local kept = 0
if cur then
  local st = string.match(cur, '[^|]*$')
  if st == 'complete' or st == 'truncated' or st == 'capped' or st == 'failed' then
    v = ARGV[2] .. '|' .. st
    kept = 1
  end
end
redis.call('HSET', KEYS[1], ARGV[1], v)
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return kept
`)

// SetPost records a post's comment-collection state for the job. A post
// the job already collected keeps its state (the job's refresh of an older
// post may finish before the timeline reaches it) and SetPost reports it, so
// the caller does not read it again.
func (t *Tracker) SetPost(ctx context.Context, job string, postID int64, createdUnix int64, reported int64, state string) (collected bool, err error) {
	n, err := setPostScript.Run(ctx, t.r, []string{key(job, "posts")}, strconv.FormatInt(postID, 10),
		strconv.FormatInt(createdUnix, 10)+"|"+strconv.FormatInt(reported, 10), state, ttl.Milliseconds()).Int()
	return n == 1, err
}

// UpdatePostState changes only the state part of a recorded post.
func (t *Tracker) UpdatePostState(ctx context.Context, job string, postID int64, state string) error {
	k := key(job, "posts")
	f := strconv.FormatInt(postID, 10)
	cur, err := t.r.HGet(ctx, k, f).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	parts := strings.SplitN(cur, "|", 3)
	if len(parts) != 3 {
		parts = []string{"0", "0", ""}
	}
	parts[2] = state
	return t.r.HSet(ctx, k, f, strings.Join(parts, "|")).Err()
}

var capPostScript = redis.NewScript(`
local v = redis.call('HGET', KEYS[1], ARGV[1])
local head = v and string.match(v, '^(.*|)' .. ARGV[2] .. '$')
if head then redis.call('HSET', KEYS[1], ARGV[1], head .. ARGV[3]) end
return 0
`)

// CapPost turns a post that was read whole into one of which part was left
// out on purpose; any other state stays.
func (t *Tracker) CapPost(ctx context.Context, job string, postID int64) error {
	return capPostScript.Run(ctx, t.r, []string{key(job, "posts")}, strconv.FormatInt(postID, 10), PostComplete, PostCapped).Err()
}

// PostState is one entry of Posts.
type PostState struct {
	PostID    int64
	CreatedAt time.Time
	Reported  int64
	State     string
}

// Posts returns every post recorded for the job.
func (t *Tracker) Posts(ctx context.Context, job string) ([]PostState, error) {
	m, err := t.r.HGetAll(ctx, key(job, "posts")).Result()
	if err != nil {
		return nil, err
	}
	out := make([]PostState, 0, len(m))
	for f, v := range m {
		id, _ := strconv.ParseInt(f, 10, 64)
		parts := strings.SplitN(v, "|", 3)
		if len(parts) != 3 {
			continue
		}
		c, _ := strconv.ParseInt(parts[0], 10, 64)
		r, _ := strconv.ParseInt(parts[1], 10, 64)
		out = append(out, PostState{PostID: id, CreatedAt: time.Unix(c, 0).UTC(), Reported: r, State: parts[2]})
	}
	return out, nil
}

// Read is the job's last reading of a post's comments.
type Read struct {
	// Began is when its first page was asked for: a comment made later may
	// be missing from it.
	Began time.Time
	// Behind: it stopped at the comments already stored, some of the others
	// may be unread, and the post was not read whole in this job.
	Behind bool
}

// ReadBegan records that a reading of the posts' comments that began at at
// brought its first page. It replaces an earlier reading in the job.
func (t *Tracker) ReadBegan(ctx context.Context, job string, at time.Time, posts ...int64) error {
	if len(posts) == 0 {
		return nil
	}
	reads := make([]any, 0, 2*len(posts))
	fields := make([]string, 0, len(posts))
	for _, p := range posts {
		f := strconv.FormatInt(p, 10)
		reads, fields = append(reads, f, at.UnixMicro()), append(fields, f)
	}
	pipe := t.r.TxPipeline()
	pipe.HSet(ctx, key(job, "reads"), reads...)
	pipe.HDel(ctx, key(job, "behind"), fields...)
	pipe.PExpire(ctx, key(job, "reads"), ttl)
	_, err := pipe.Exec(ctx)
	return err
}

// ReadBehind marks the job's last reading of the post as Behind.
func (t *Tracker) ReadBehind(ctx context.Context, job string, post int64) error {
	pipe := t.r.TxPipeline()
	pipe.HSet(ctx, key(job, "behind"), strconv.FormatInt(post, 10), 1)
	pipe.PExpire(ctx, key(job, "behind"), ttl)
	_, err := pipe.Exec(ctx)
	return err
}

// Reads returns the job's last reading of each post it read.
func (t *Tracker) Reads(ctx context.Context, job string) (map[int64]Read, error) {
	pipe := t.r.Pipeline()
	reads, behind := pipe.HGetAll(ctx, key(job, "reads")), pipe.HGetAll(ctx, key(job, "behind"))
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	out := make(map[int64]Read, len(reads.Val()))
	for f, v := range reads.Val() {
		id, err1 := strconv.ParseInt(f, 10, 64)
		us, err2 := strconv.ParseInt(v, 10, 64)
		if err1 == nil && err2 == nil {
			_, b := behind.Val()[f]
			out[id] = Read{Began: time.UnixMicro(us).UTC(), Behind: b}
		}
	}
	return out, nil
}

// ReadPost is a post whose own comments a job has read. Reply threads, and
// the job's other posts, may still wait.
type ReadPost struct {
	PostID     int64
	Job, State string
	value      string
}

// Key tells this reading of the post from every other.
func (r ReadPost) Key() string { return strconv.FormatInt(r.PostID, 10) + "=" + r.value }

// PostRead records that the job has read the post's own comments, which left
// it in state, so that what is stored of them is counted now and not only
// when the job ends. A later reading of the post replaces it.
func (t *Tracker) PostRead(ctx context.Context, job string, post int64, state string) error {
	if job == "" {
		return nil
	}
	pipe := t.r.TxPipeline()
	pipe.HSet(ctx, postsReadKey, strconv.FormatInt(post, 10), job+"|"+state+"|"+strconv.FormatInt(time.Now().UnixNano(), 10))
	pipe.PExpire(ctx, postsReadKey, ttl)
	_, err := pipe.Exec(ctx)
	return err
}

// PostsRead returns up to n posts recorded by PostRead. They stay until
// ClearPostsRead.
func (t *Tracker) PostsRead(ctx context.Context, n int) ([]ReadPost, error) {
	kv, err := t.r.HRandFieldWithValues(ctx, postsReadKey, n).Result()
	if err != nil {
		return nil, err
	}
	out := make([]ReadPost, 0, len(kv))
	for _, x := range kv {
		id, _ := strconv.ParseInt(x.Key, 10, 64)
		r := ReadPost{PostID: id, value: x.Value}
		r.Job, r.State, _ = strings.Cut(x.Value, "|")
		r.State, _, _ = strings.Cut(r.State, "|")
		out = append(out, r)
	}
	return out, nil
}

var clearPostsReadScript = redis.NewScript(`
for i = 1, #ARGV, 2 do
  if redis.call('HGET', KEYS[1], ARGV[i]) == ARGV[i+1] then
    redis.call('HDEL', KEYS[1], ARGV[i])
  end
end
return 0
`)

// ClearPostsRead drops the readings, but not one recorded meanwhile.
func (t *Tracker) ClearPostsRead(ctx context.Context, reads []ReadPost) error {
	args := make([]any, 0, 2*len(reads))
	for _, r := range reads {
		args = append(args, r.PostID, r.value)
	}
	return clearPostsReadScript.Run(ctx, t.r, []string{postsReadKey}, args...).Err()
}

// tailPosts is how many posts at the end of a timeline scan decide how far
// back it looked: one or two of them may be out of order (an old post shared
// or moved up), as crawler.consecutive_old_stop also takes them to be.
const tailPosts = 3

// looked is what a job's timeline scan has looked through so far.
type looked struct {
	Tail   []int64 `json:"tail,omitempty"` // creation times of the last posts read, pinned ones aside
	Newest int64   `json:"newest,omitempty"`
	End    bool    `json:"end,omitempty"` // the timeline has no more posts
}

// Looked records one page of the job's timeline scan: the creation times of
// its posts in the timeline's order (pinned ones, which stand outside it,
// apart), and whether the timeline ended there. A page read again after a
// failure only repeats posts.
func (t *Tracker) Looked(ctx context.Context, job string, posts, pinned []time.Time, end bool) error {
	l, err := t.looked(ctx, job)
	if err != nil {
		return err
	}
	for _, p := range posts {
		l.Tail = append(l.Tail, p.Unix())
		l.Newest = max(l.Newest, p.Unix())
	}
	for _, p := range pinned {
		l.Newest = max(l.Newest, p.Unix())
	}
	l.Tail = l.Tail[max(0, len(l.Tail)-tailPosts):]
	l.End = end
	b, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return t.r.Set(ctx, key(job, "looked"), b, ttl).Err()
}

func (t *Tracker) looked(ctx context.Context, job string) (l looked, err error) {
	b, err := t.r.Get(ctx, key(job, "looked")).Bytes()
	if errors.Is(err, redis.Nil) {
		return l, nil
	}
	if err != nil {
		return l, err
	}
	return l, json.Unmarshal(b, &l)
}

// Window is the stretch of the page's timeline the job looked through: from
// the oldest post it surely reached to the newest it saw. Both are zero when
// it read no post of the timeline. While more posts follow, the newest of the
// last few read counts as the oldest reached, so that one old post out of
// order doesn't claim the ones before it.
func (t *Tracker) Window(ctx context.Context, job string) (from, to time.Time, err error) {
	l, err := t.looked(ctx, job)
	if err != nil || len(l.Tail) == 0 {
		return from, to, err
	}
	oldest := slices.Max(l.Tail)
	if l.End {
		oldest = slices.Min(l.Tail)
	}
	return time.Unix(oldest, 0).UTC(), time.Unix(l.Newest, 0).UTC(), nil
}

// Full passes. A post task that reads a known post's comments from the
// start (a recrawl, or a full job on a post crawled before) begins a pass
// for its lineage, appends the top-level comments of every page it reads
// (id and reply count) to the post's seen list, and marks the post when it
// reached the last page. The finalizer then compares the post's stored
// comments with the seen list. Entries are packed 12 bytes each, appended,
// so a retried page only repeats entries, and several lineages of one post
// only add to the list.

// BeginPass records the start of lineage's full pass over post. Calling it
// again keeps the first start.
func (t *Tracker) BeginPass(ctx context.Context, job, lineage string, postID int64, start time.Time) error {
	k := key(job, "passes")
	pipe := t.r.TxPipeline()
	pipe.HSetNX(ctx, k, lineage, strconv.FormatInt(postID, 10)+"|"+strconv.FormatInt(start.UnixMilli(), 10))
	pipe.PExpire(ctx, k, ttl)
	_, err := pipe.Exec(ctx)
	return err
}

// InPass reports whether lineage began a full pass.
func (t *Tracker) InPass(ctx context.Context, job, lineage string) (bool, error) {
	return t.r.HExists(ctx, key(job, "passes"), lineage).Result()
}

func seenKey(job string, postID int64) string { return key(job, "seen:"+strconv.FormatInt(postID, 10)) }

// SeenComment is a top-level comment a pass read, with the reply count
// Facebook gave for it.
type SeenComment struct {
	ID      int64
	Replies int64
}

const seenSize = 12

// AddSeen appends comments to post's seen list.
func (t *Tracker) AddSeen(ctx context.Context, job string, postID int64, cs []SeenComment) error {
	if len(cs) == 0 {
		return nil
	}
	buf := make([]byte, 0, seenSize*len(cs))
	for _, c := range cs {
		buf = binary.BigEndian.AppendUint64(buf, uint64(c.ID))
		buf = binary.BigEndian.AppendUint32(buf, uint32(min(max(c.Replies, 0), math.MaxUint32)))
	}
	k := seenKey(job, postID)
	pipe := t.r.TxPipeline()
	pipe.Append(ctx, k, string(buf))
	pipe.PExpire(ctx, k, ttl)
	_, err := pipe.Exec(ctx)
	return err
}

// EndPass marks post as read to its last page by lineage's pass; reported
// is the comment count Facebook gave on that page (0 = none).
func (t *Tracker) EndPass(ctx context.Context, job, lineage string, postID int64, postCreated time.Time, reported int64) error {
	v, err := t.r.HGet(ctx, key(job, "passes"), lineage).Result()
	if err != nil {
		return fmt.Errorf("jobs: end pass: %w", err)
	}
	_, start, _ := strings.Cut(v, "|")
	k := key(job, "passed")
	pipe := t.r.TxPipeline()
	pipe.HSet(ctx, k, strconv.FormatInt(postID, 10),
		strconv.FormatInt(postCreated.Unix(), 10)+"|"+start+"|"+strconv.FormatInt(reported, 10))
	pipe.PExpire(ctx, k, ttl)
	_, err = pipe.Exec(ctx)
	return err
}

// Pass is a post read in full during the job.
type Pass struct {
	PostID      int64
	PostCreated time.Time
	Start       time.Time
	// Reported is Facebook's comment count at the end of the pass, 0 when it
	// gave none, or RepliesUnread.
	Reported int64
}

// RepliesUnread is the Pass.Reported of a read without a count whose job
// leaves the replies out: how many are new isn't known, so no earlier count
// can be compared with it.
const RepliesUnread = -1

// Passes returns the posts read in full, and every post with a seen list
// (complete or not), so the caller can clear them all.
func (t *Tracker) Passes(ctx context.Context, job string) (done []Pass, posts []int64, err error) {
	m, err := t.r.HGetAll(ctx, key(job, "passed")).Result()
	if err != nil {
		return nil, nil, err
	}
	for f, v := range m {
		id, _ := strconv.ParseInt(f, 10, 64)
		parts := strings.Split(v, "|")
		if len(parts) != 3 {
			continue
		}
		cu, _ := strconv.ParseInt(parts[0], 10, 64)
		su, _ := strconv.ParseInt(parts[1], 10, 64)
		rep, _ := strconv.ParseInt(parts[2], 10, 64)
		done = append(done, Pass{PostID: id, PostCreated: time.Unix(cu, 0).UTC(), Start: time.UnixMilli(su).UTC(), Reported: rep})
	}
	begun, err := t.r.HVals(ctx, key(job, "passes")).Result()
	if err != nil {
		return nil, nil, err
	}
	uniq := map[int64]bool{}
	for _, v := range begun {
		p, _, _ := strings.Cut(v, "|")
		if id, err := strconv.ParseInt(p, 10, 64); err == nil && !uniq[id] {
			uniq[id] = true
			posts = append(posts, id)
		}
	}
	return done, posts, nil
}

// Seen returns post's seen comments: id to reply count (the latest read).
func (t *Tracker) Seen(ctx context.Context, job string, postID int64) (map[int64]int64, error) {
	b, err := t.r.Get(ctx, seenKey(job, postID)).Bytes()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make(map[int64]int64, len(b)/seenSize)
	for i := 0; i+seenSize <= len(b); i += seenSize {
		out[int64(binary.BigEndian.Uint64(b[i:]))] = int64(binary.BigEndian.Uint32(b[i+8:]))
	}
	return out, nil
}

// ClearPasses drops the pass records and seen lists of posts.
func (t *Tracker) ClearPasses(ctx context.Context, job string, posts []int64) error {
	pipe := t.r.TxPipeline()
	for _, p := range posts {
		pipe.Del(ctx, seenKey(job, p))
	}
	pipe.Del(ctx, key(job, "passed"), key(job, "passes"))
	_, err := pipe.Exec(ctx)
	return err
}

// Status is the live state of a job.
type Status struct {
	Pending      int64
	Spawned      int64
	Done         int64
	Counters     map[string]int64
	LastActivity time.Time
}

func (t *Tracker) Status(ctx context.Context, job string) (Status, error) {
	pipe := t.r.Pipeline()
	pending := pipe.Get(ctx, key(job, "pending"))
	spawned := pipe.SCard(ctx, key(job, "spawned"))
	done := pipe.SCard(ctx, key(job, "done"))
	counters := pipe.HGetAll(ctx, key(job, "counters"))
	last := pipe.Get(ctx, key(job, "last"))
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return Status{}, err
	}
	s := Status{Spawned: spawned.Val(), Done: done.Val(), Counters: map[string]int64{}}
	s.Pending, _ = strconv.ParseInt(pending.Val(), 10, 64)
	for k, v := range counters.Val() {
		s.Counters[k], _ = strconv.ParseInt(v, 10, 64)
	}
	if l, err := strconv.ParseInt(last.Val(), 10, 64); err == nil {
		s.LastActivity = time.Unix(l, 0).UTC()
	}
	return s, nil
}

// Cancel flags a job; workers check it between pages.
func (t *Tracker) Cancel(ctx context.Context, job string) error {
	return t.r.Set(ctx, key(job, "cancel"), "1", ttl).Err()
}

func (t *Tracker) Cancelled(ctx context.Context, job string) bool {
	if job == "" {
		return false
	}
	n, err := t.r.Exists(ctx, key(job, "cancel")).Result()
	return err == nil && n > 0
}

// ReadyToFinalize returns up to n jobs ready for finalisation. They stay
// in the set until Finalized, so a finaliser that stops before finishing
// them leaves them to the next one.
func (t *Tracker) ReadyToFinalize(ctx context.Context, n int64) ([]string, error) {
	return t.r.SRandMemberN(ctx, FinalizeSet, n).Result()
}

// Finalized removes a finalised job from the set.
func (t *Tracker) Finalized(ctx context.Context, job string) error {
	return t.r.SRem(ctx, FinalizeSet, job).Err()
}

// Expire shortens the retention of a finished job's keys.
func (t *Tracker) Expire(ctx context.Context, job string, d time.Duration) error {
	pipe := t.r.Pipeline()
	for _, n := range []string{"spawned", "done", "pending", "counters", "last", "posts", "cancel", "passes", "passed", "looked", "reads", "behind"} {
		pipe.PExpire(ctx, key(job, n), d)
	}
	_, err := pipe.Exec(ctx)
	return err
}
