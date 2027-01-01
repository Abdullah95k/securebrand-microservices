// Package checkpoint stores short-lived crawl progress in Redis: resume
// points within a pagination stream, completed-task markers, stream leases
// and per-post/thread caches used to decide whether a re-scrape is needed.
package checkpoint

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// State is the resume point of one task segment.
type State struct {
	Cursor         string `json:"cursor"`
	Pages          int    `json:"pages"`
	PostsSeen      int64  `json:"posts_seen,omitempty"`
	ConsecutiveOld int32  `json:"consecutive_old,omitempty"`
	NewestSeenUnix int64  `json:"newest_seen,omitempty"`
	ItemsSeen      int64  `json:"items_seen,omitempty"`
	// NewSeen counts the items newer than the newest one stored before the
	// pass (all of them without one).
	NewSeen int64 `json:"new_seen,omitempty"`
	// LateSeen counts the comments that came after Facebook gave the count
	// the pass was queued with.
	LateSeen int64 `json:"late_seen,omitempty"`
	// Top is the PostScope.top_left that the segment began with, for a
	// redelivered copy of its task.
	Top int64 `json:"top,omitempty"`
	// TopSeen counts the comments read so far towards Top, without replies.
	TopSeen int64 `json:"top_seen,omitempty"`
	// LeftOut: reply threads were left out because of crawler.less_important.
	LeftOut bool `json:"left_out,omitempty"`
	// Walls counts login walls hit at WallCursor on distinct identities.
	Walls      int    `json:"walls,omitempty"`
	WallCursor string `json:"wall_cursor,omitempty"`
	// Began is when the read of a post's comments sent its first request
	// (unix ms; 0 = not known).
	Began int64 `json:"began,omitempty"`
	// Whole: the segment's task asked for what is new, and reads the post
	// whole instead. A redelivered copy of the task still asks for what is
	// new, but Cursor belongs to the whole read.
	Whole bool `json:"whole,omitempty"`
	// Counters of the pages this segment already read, so a retried or
	// redelivered segment that resumes at Cursor reports them too.
	Counters map[string]int64 `json:"counters,omitempty"`
}

// Resume adds the saved counters to c.
func (s State) Resume(c map[string]int64) {
	for k, v := range s.Counters {
		c[k] += v
	}
}

// Store is the Redis-backed store.
type Store struct {
	r *redis.Client
}

func New(r *redis.Client) *Store { return &Store{r: r} }

func ckptKey(lineage string, seq uint32) string {
	return "ckpt:" + lineage + ":" + strconv.FormatUint(uint64(seq), 10)
}

// Load returns the checkpoint of a segment, or ok=false.
func (s *Store) Load(ctx context.Context, lineage string, seq uint32) (State, bool, error) {
	b, err := s.r.Get(ctx, ckptKey(lineage, seq)).Bytes()
	if errors.Is(err, redis.Nil) {
		return State{}, false, nil
	}
	if err != nil {
		return State{}, false, err
	}
	var st State
	if err := json.Unmarshal(b, &st); err != nil {
		return State{}, false, nil
	}
	return st, true, nil
}

// Save writes a checkpoint (24h TTL).
func (s *Store) Save(ctx context.Context, lineage string, seq uint32, st State) error {
	b, _ := json.Marshal(st)
	return s.r.Set(ctx, ckptKey(lineage, seq), b, 24*time.Hour).Err()
}

// Saw notes posts that a timeline scan gave, for its end (Seen), whatever
// run or segment of it gets there. at is when they were asked for; the first
// one is the scan's beginning.
func (s *Store) Saw(ctx context.Context, lineage string, at time.Time, posts []int64) error {
	k := "saw:" + lineage
	_, err := s.r.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSetNX(ctx, k, "began", at.UnixMilli())
		for _, id := range posts {
			p.HSet(ctx, k, strconv.FormatInt(id, 10), "")
		}
		p.Expire(ctx, k, 24*time.Hour)
		return nil
	})
	return err
}

// Seen returns when a timeline scan began and the posts it gave; a zero time
// when nothing is known of it.
func (s *Store) Seen(ctx context.Context, lineage string) (began time.Time, posts []int64, err error) {
	m, err := s.r.HGetAll(ctx, "saw:"+lineage).Result()
	if err != nil {
		return time.Time{}, nil, err
	}
	posts = []int64{} // none isn't the same as not known, to a database either
	for k, v := range m {
		if k == "began" {
			if ms, err := strconv.ParseInt(v, 10, 64); err == nil {
				began = time.UnixMilli(ms)
			}
		} else if id, err := strconv.ParseInt(k, 10, 64); err == nil {
			posts = append(posts, id)
		}
	}
	return began, posts, nil
}

// doneTTL is how long a task's completion, and the next segment it
// announced, are remembered.
const doneTTL = 7 * 24 * time.Hour

// End is what a finished task reports to its job. It is kept with the done
// mark until the job has it (Reported): a crash between the two must not
// lose it, since the redelivered copy only sees that the task is done.
type End struct {
	Counters map[string]int64 `json:"counters,omitempty"`
	// Unsent is the next segment an earlier run of the task announced
	// (Announce) though this one read the rest of the stream itself.
	Unsent string `json:"unsent,omitempty"`
}

// Done reports whether a task already completed, and what its job may not
// know yet.
func (s *Store) Done(ctx context.Context, taskID string) (End, bool, error) {
	b, err := s.r.Get(ctx, "done:"+taskID).Bytes()
	if errors.Is(err, redis.Nil) {
		return End{}, false, nil
	}
	if err != nil {
		return End{}, false, err
	}
	var e End
	if json.Unmarshal(b, &e) != nil {
		return End{}, true, nil // "1": reported
	}
	return e, true, nil
}

// MarkDone records task completion (7d TTL), and that of the segment it
// makes unnecessary: a copy that was sent after all is skipped.
func (s *Store) MarkDone(ctx context.Context, taskID string, e End) error {
	b, _ := json.Marshal(e)
	_, err := s.r.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, "done:"+taskID, b, doneTTL)
		if e.Unsent != "" {
			p.Set(ctx, "done:"+e.Unsent, "1", doneTTL)
		}
		return nil
	})
	return err
}

// Reported drops what MarkDone kept for the job, to save memory; the task
// stays done.
func (s *Store) Reported(ctx context.Context, taskID string) error {
	return s.r.Set(ctx, "done:"+taskID, "1", doneTTL).Err()
}

// Announce records the next segment a task that yields is about to add to
// its job and send. A crash in between leaves it in the job but unsent.
func (s *Store) Announce(ctx context.Context, taskID, next string) error {
	return s.r.Set(ctx, "next:"+taskID, next, doneTTL).Err()
}

// Announced returns the next segment a run of the task announced, or "".
func (s *Store) Announced(ctx context.Context, taskID string) (string, error) {
	next, err := s.r.Get(ctx, "next:"+taskID).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return next, err
}

// ClearDone forgets a task's completion, for a dead-lettered task replayed
// on purpose, and that of the next segment it closed (End.Unsent): the
// replay may yield and need it.
func (s *Store) ClearDone(ctx context.Context, taskID string) error {
	next, err := s.Announced(ctx, taskID)
	if err != nil {
		return err
	}
	keys := []string{"done:" + taskID}
	if next != "" {
		keys = append(keys, "done:"+next, "next:"+taskID)
	}
	return s.r.Del(ctx, keys...).Err()
}

var extendScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0`)

var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

// Lease is an exclusive claim on a pagination stream.
type Lease struct {
	s      *Store
	key    string
	owner  string
	cancel context.CancelFunc
	done   chan struct{}
}

// Acquire claims scope for owner, one run of a task: while it runs, no other
// run gets the stream, not even another copy of the same task (a segment
// redelivered while its first run still goes). The lease is kept alive
// until Release; one left by a run that died expires after ttl.
func (s *Store) Acquire(ctx context.Context, scope, owner string, ttl time.Duration) (*Lease, bool, error) {
	k := "lease:" + scope
	ok, err := s.r.SetNX(ctx, k, owner, ttl).Result()
	if err != nil || !ok {
		return nil, false, err
	}
	hctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	l := &Lease{s: s, key: k, owner: owner, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(l.done)
		t := time.NewTicker(ttl / 3)
		defer t.Stop()
		for {
			select {
			case <-hctx.Done():
				return
			case <-t.C:
				extendScript.Run(hctx, s.r, []string{k}, owner, ttl.Milliseconds())
			}
		}
	}()
	return l, true, nil
}

// Release drops the lease if still owned.
func (l *Lease) Release(ctx context.Context) {
	l.cancel()
	<-l.done
	releaseScript.Run(context.WithoutCancel(ctx), l.s.r, []string{l.key}, l.owner)
}

// PostCache remembers what was collected for a post across jobs.
type PostCache struct {
	Reported        int64 `json:"reported"`
	NewestComment   int64 `json:"newest_comment"`
	ThreadsComplete bool  `json:"threads_complete"`
	// ReadAt and FullAt are when its comments were last read, and when a
	// whole read of them last ended (unix; 0 = not known). A whole read ends
	// at the last comment, at a wall, or at the cap of a scheduled job; one
	// that ends at the cap of an on-demand job doesn't count.
	ReadAt int64 `json:"read_at,omitempty"`
	FullAt int64 `json:"full_at,omitempty"`
	// Left: comments were left unread, or may have been, and no reading has
	// taken the post whole since.
	Left bool `json:"left,omitempty"`
	// Answered is Facebook's count in the comments' own last answer (0 =
	// not known); Reported is the timeline's.
	Answered int64 `json:"answered,omitempty"`
	// Began and FullBegan are when the last scheduled or backfill read of
	// its comments, and the last whole one, sent their first request (unix
	// ms; 0 = not known). Covers is the comment count that the last one
	// accounts for.
	Began     int64 `json:"began,omitempty"`
	FullBegan int64 `json:"full_began,omitempty"`
	Covers    int64 `json:"covers,omitempty"`
	// Late is how many of the comments read came after the count in Reported
	// was given, while the task waited: the next count has them too.
	Late int64 `json:"late,omitempty"`
	// TopOnly: only the post's top comments were read, because it was old
	// and its page less important. LeftOut: those and short reply threads
	// left out for that reason, until a reading takes all of them.
	TopOnly bool `json:"top_only,omitempty"`
	LeftOut bool `json:"left_out,omitempty"`
}

// ReadToEnd reports whether a whole read of the post's comments ever ended.
// Until one does, reads of what is new would leave out for good the older
// comments that none has brought.
func (pc PostCache) ReadToEnd() bool { return pc.FullAt > 0 }

const cacheTTL = 45 * 24 * time.Hour

func (s *Store) GetPost(ctx context.Context, postID int64) (PostCache, bool) {
	b, err := s.r.Get(ctx, "pc:"+strconv.FormatInt(postID, 10)).Bytes()
	if err != nil {
		return PostCache{}, false
	}
	var pc PostCache
	if json.Unmarshal(b, &pc) != nil {
		return PostCache{}, false
	}
	return pc, true
}

func (s *Store) SetPost(ctx context.Context, postID int64, pc PostCache) error {
	b, _ := json.Marshal(pc)
	return s.r.Set(ctx, "pc:"+strconv.FormatInt(postID, 10), b, cacheTTL).Err()
}

// MarkIncomplete records that some of a post's comments were not collected
// after its pass ended: a reply thread was cut short or dead-lettered. The
// post's next pass reads it whole (see Incomplete). Each mark is distinct,
// so a pass clears only the mark it began with.
func (s *Store) MarkIncomplete(ctx context.Context, postID int64) error {
	return s.r.Set(ctx, "pi:"+strconv.FormatInt(postID, 10), strconv.FormatInt(time.Now().UnixNano(), 10), cacheTTL).Err()
}

// Incomplete returns the post's mark ("" for none).
func (s *Store) Incomplete(ctx context.Context, postID int64) string {
	v, _ := s.r.Get(ctx, "pi:"+strconv.FormatInt(postID, 10)).Result()
	return v
}

// IncompleteAmong returns those of the posts that carry a mark.
func (s *Store) IncompleteAmong(ctx context.Context, postIDs []int64) (map[int64]bool, error) {
	out := map[int64]bool{}
	for ids := range slices.Chunk(postIDs, 1000) {
		keys := make([]string, len(ids))
		for i, id := range ids {
			keys[i] = "pi:" + strconv.FormatInt(id, 10)
		}
		vs, err := s.r.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, err
		}
		for i, v := range vs {
			if v != nil {
				out[ids[i]] = true
			}
		}
	}
	return out, nil
}

var clearMarkScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
`)

// ClearIncomplete removes the mark if it is still the one a whole read of
// the post began with: one set since (a thread of that read lost too) stays.
func (s *Store) ClearIncomplete(ctx context.Context, postID int64, mark string) error {
	return clearMarkScript.Run(ctx, s.r, []string{"pi:" + strconv.FormatInt(postID, 10)}, mark).Err()
}

// MarkLeftOut records that a reply thread of the post was left out while
// another of its threads was read, or that waited in a queue: the post's own
// reading doesn't know of it (PostCache.LeftOut).
func (s *Store) MarkLeftOut(ctx context.Context, postID int64) error {
	return s.r.Set(ctx, "po:"+strconv.FormatInt(postID, 10), 1, cacheTTL).Err()
}

func (s *Store) LeftOut(ctx context.Context, postID int64) bool {
	n, _ := s.r.Exists(ctx, "po:"+strconv.FormatInt(postID, 10)).Result()
	return n > 0
}

func (s *Store) ClearLeftOut(ctx context.Context, postID int64) error {
	return s.r.Del(ctx, "po:"+strconv.FormatInt(postID, 10)).Err()
}

// lookTTL outlasts any interval between two checks of a page.
const lookTTL = 7 * 24 * time.Hour

// LookedBack is when a check of the page last read its timeline back through
// the last days to the end (zero: not known).
func (s *Store) LookedBack(ctx context.Context, pageID int64) time.Time {
	v, err := s.r.Get(ctx, "pl:"+strconv.FormatInt(pageID, 10)).Int64()
	if err != nil {
		return time.Time{}
	}
	return time.Unix(v, 0)
}

func (s *Store) SetLookedBack(ctx context.Context, pageID int64, at time.Time) error {
	return s.r.Set(ctx, "pl:"+strconv.FormatInt(pageID, 10), at.Unix(), lookTTL).Err()
}

// GetThread returns the reply count collected last time for a comment.
func (s *Store) GetThread(ctx context.Context, commentID int64) (int64, bool) {
	v, err := s.r.Get(ctx, "tc:"+strconv.FormatInt(commentID, 10)).Int64()
	if err != nil {
		return 0, false
	}
	return v, true
}

func (s *Store) SetThread(ctx context.Context, commentID, replies int64) error {
	return s.r.Set(ctx, "tc:"+strconv.FormatInt(commentID, 10), replies, cacheTTL).Err()
}
