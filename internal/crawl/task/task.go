// Package task builds and identifies crawl tasks.
package task

import (
	"crypto/sha256"
	"encoding/base32"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

var b32 = base32.StdEncoding.WithPadding(base32.NoPadding)

func hashID(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return strings.ToLower(b32.EncodeToString(h[:20]))
}

// ScopeKey identifies the stream a task paginates; used for leases.
func ScopeKey(t *taskv1.Task) string {
	switch s := t.Scope.(type) {
	case *taskv1.Task_Page:
		if len(s.Page.CountsOf) > 0 {
			return "counts:" + strconv.FormatInt(s.Page.PageId, 10) // beside the page's own scan
		}
		if s.Page.PageId != 0 {
			return "page:" + strconv.FormatInt(s.Page.PageId, 10)
		}
		return "pageref:" + s.Page.PageRef
	case *taskv1.Task_Post:
		return "post:" + strconv.FormatInt(s.Post.PostId, 10)
	case *taskv1.Task_Thread:
		return "thread:" + strconv.FormatInt(s.Thread.CommentId, 10)
	case *taskv1.Task_Missing:
		return "missing:" + strconv.FormatInt(s.Missing.PageId, 10) + ":" + strconv.FormatInt(s.Missing.FromPost, 10)
	case *taskv1.Task_Media:
		return "media:" + s.Media.GetMedia().GetMediaId()
	case *taskv1.Task_Search:
		// One search per keyword and window: a run queued twice for the
		// same window is one task.
		return "search:" + strconv.FormatInt(s.Search.KeywordId, 10) + ":" + strconv.FormatInt(s.Search.GetUntil().GetSeconds(), 10)
	case *taskv1.Task_Check:
		// One task per queueing: a recheck months later is a task of its
		// own, not one already done.
		return "check:" + s.Check.AccountRef + ":" + strconv.FormatInt(s.Check.GetQueuedAt().AsTime().UnixMicro(), 10)
	}
	return "unknown"
}

// GoesFirst reports whether t goes before the rest of the scheduled lane
// (crawler.new_posts): the comments and replies of a new post, and those of
// any post of a hot page, which would else wait behind every other page's;
// with hot_timelines a hot page's timeline too, but not the daily scan that
// only looks at the counts of its older posts.
// Whether missing posts are gone (MissingScope) is asked there too: a few
// requests, and only when posts are missing.
func GoesFirst(t *taskv1.Task, c config.NewPosts, now time.Time) bool {
	if !c.Enabled || c.MaxAge <= 0 || t.Lane != taskv1.Lane_LANE_P1 {
		return false
	}
	var created *timestamppb.Timestamp
	switch s := t.Scope.(type) {
	case *taskv1.Task_Page:
		return c.HotTimelines && t.Hot && len(s.Page.CountsOf) == 0
	case *taskv1.Task_Post:
		created = s.Post.PostCreatedAt
	case *taskv1.Task_Thread:
		created = s.Thread.PostCreatedAt
	case *taskv1.Task_Missing:
		return true
	default:
		return false
	}
	return t.Hot || (created != nil && now.Sub(created.AsTime()) < c.MaxAge)
}

// Topic returns the topic t waits in: its lane's, or the one read before it.
// A post that is no longer new goes on in its lane's.
func Topic(t *taskv1.Task, c config.NewPosts, now time.Time) string {
	if GoesFirst(t, c, now) {
		return topics.NewPosts(t.Kind)
	}
	return topics.Task(t.Kind, t.Lane)
}

// Finalize sets the deterministic task id (and lineage for a new stream).
func Finalize(t *taskv1.Task) *taskv1.Task {
	if t.LineageId == "" {
		t.LineageId = hashID("lineage", t.JobId, t.Kind.String(), ScopeKey(t), t.Mode.String())
	}
	t.TaskId = hashID(t.JobId, t.Kind.String(), ScopeKey(t), t.Mode.String(), t.LineageId, strconv.FormatUint(uint64(t.Seq), 10))
	if t.EnqueuedAt == nil {
		t.EnqueuedAt = timestamppb.Now()
	}
	return t
}

// Continuation returns the next segment of the same stream.
func Continuation(t *taskv1.Task, cursor string) *taskv1.Task {
	c := cloneShallow(t)
	c.Seq = t.Seq + 1
	c.Cursor = cursor
	c.Attempt, c.Stalls, c.Waits = 0, 0, 0
	c.EnqueuedAt = nil
	return Finalize(c)
}

// Retry returns the same task (same id) with attempt incremented. The worker
// sets Stalls, which only it can tell from the task's checkpoint.
func Retry(t *taskv1.Task, cursor string) *taskv1.Task {
	c := cloneShallow(t)
	c.EnqueuedAt = t.EnqueuedAt // when it was first queued
	c.Attempt = t.Attempt + 1
	if cursor != "" {
		c.Cursor = cursor
	}
	return c
}

func cloneShallow(t *taskv1.Task) *taskv1.Task {
	c := &taskv1.Task{
		TaskId: t.TaskId, LineageId: t.LineageId, Seq: t.Seq, JobId: t.JobId, Lane: t.Lane, Kind: t.Kind,
		Mode: t.Mode, Cursor: t.Cursor, Limits: t.Limits, Affinity: t.Affinity, Attempt: t.Attempt, Stalls: t.Stalls, Waits: t.Waits, Trace: t.Trace,
		Hot: t.Hot,
	}
	switch s := t.Scope.(type) {
	case *taskv1.Task_Page:
		c.Scope = &taskv1.Task_Page{Page: proto.Clone(s.Page).(*taskv1.PageScope)}
	case *taskv1.Task_Post:
		c.Scope = &taskv1.Task_Post{Post: proto.Clone(s.Post).(*taskv1.PostScope)}
	case *taskv1.Task_Thread:
		c.Scope = &taskv1.Task_Thread{Thread: proto.Clone(s.Thread).(*taskv1.ThreadScope)}
	case *taskv1.Task_Missing:
		c.Scope = &taskv1.Task_Missing{Missing: proto.Clone(s.Missing).(*taskv1.MissingScope)}
	case *taskv1.Task_Media:
		c.Scope = s
	case *taskv1.Task_Search:
		c.Scope = &taskv1.Task_Search{Search: proto.Clone(s.Search).(*taskv1.SearchScope)}
	case *taskv1.Task_Check:
		c.Scope = &taskv1.Task_Check{Check: proto.Clone(s.Check).(*taskv1.CheckScope)}
	}
	return c
}

// NewPage creates the root task of a page job.
func NewPage(jobID string, lane taskv1.Lane, mode fbv1.CrawlMode, ref string, pageID int64, url string, lim *taskv1.Limits) *taskv1.Task {
	return Finalize(&taskv1.Task{
		JobId: jobID, Lane: lane, Kind: taskv1.Kind_KIND_PAGE, Mode: mode, Limits: lim,
		Scope: &taskv1.Task_Page{Page: &taskv1.PageScope{PageRef: ref, PageId: pageID, Url: url}},
	})
}

// NewCounts creates the task that reads some of a page's older posts' counts
// once more, in the job of root (the page's own task).
func NewCounts(root *taskv1.Task, posts []int64, from time.Time) *taskv1.Task {
	p := root.GetPage()
	return Finalize(&taskv1.Task{
		JobId: root.JobId, Lane: root.Lane, Kind: taskv1.Kind_KIND_PAGE, Mode: root.Mode, Limits: root.Limits, Hot: root.Hot,
		Scope: &taskv1.Task_Page{Page: &taskv1.PageScope{PageRef: p.PageRef, PageId: p.PageId, CountsOf: posts, CountsFrom: timestamppb.New(from)}},
	})
}

// NewPost creates a comments task for a post.
func NewPost(parent *taskv1.Task, mode fbv1.CrawlMode, s *taskv1.PostScope) *taskv1.Task {
	return Finalize(&taskv1.Task{
		JobId: parent.JobId, Lane: parent.Lane, Kind: taskv1.Kind_KIND_POST, Mode: mode, Limits: parent.Limits,
		Scope: &taskv1.Task_Post{Post: s}, Trace: parent.Trace, Hot: parent.Hot,
	})
}

// NewMissing creates the task that asks whether a page's missing posts are
// gone, from the neighbours of post on (0 = none), in parent's job.
func NewMissing(parent *taskv1.Task, page, post int64) *taskv1.Task {
	return Finalize(&taskv1.Task{
		JobId: parent.JobId, Lane: parent.Lane, Kind: taskv1.Kind_KIND_POST, Mode: parent.Mode, Limits: parent.Limits,
		Scope: &taskv1.Task_Missing{Missing: &taskv1.MissingScope{PageId: page, FromPost: post}}, Trace: parent.Trace, Hot: parent.Hot,
	})
}

// NewThread creates a replies task.
func NewThread(parent *taskv1.Task, mode fbv1.CrawlMode, s *taskv1.ThreadScope) *taskv1.Task {
	return Finalize(&taskv1.Task{
		JobId: parent.JobId, Lane: parent.Lane, Kind: taskv1.Kind_KIND_THREAD, Mode: mode, Limits: parent.Limits,
		Scope: &taskv1.Task_Thread{Thread: s}, Trace: parent.Trace, Hot: parent.Hot,
	})
}

// NewMedia creates a download task. Media tasks are not part of job
// accounting: a job completes when its data is stored, not when media is.
func NewMedia(jobID string, m *fbv1.Media) *taskv1.Task {
	return Finalize(&taskv1.Task{
		JobId: jobID, Kind: taskv1.Kind_KIND_MEDIA, Lane: taskv1.Lane_LANE_P1,
		Scope: &taskv1.Task_Media{Media: &taskv1.MediaScope{Media: m}},
	})
}

// NewCheck creates the check of an account (mentions), queued at
// queuedAt. Checks are not part of any job.
func NewCheck(ref string, id int64, queuedAt time.Time) *taskv1.Task {
	return Finalize(&taskv1.Task{
		Kind: taskv1.Kind_KIND_CHECK, Lane: taskv1.Lane_LANE_P1,
		Scope: &taskv1.Task_Check{Check: &taskv1.CheckScope{AccountRef: ref, AccountId: id, QueuedAt: timestamppb.New(queuedAt)}},
	})
}

// NewSearch creates a discovery search for keyword id: posts mentioning
// term in [since, until). Searches are not part of any job.
func NewSearch(keywordID int64, term, lang string, since, until time.Time) *taskv1.Task {
	return Finalize(&taskv1.Task{
		Kind: taskv1.Kind_KIND_SEARCH, Lane: taskv1.Lane_LANE_P1,
		Scope: &taskv1.Task_Search{Search: &taskv1.SearchScope{KeywordId: keywordID, Term: term, Language: lang,
			Since: timestamppb.New(since), Until: timestamppb.New(until)}},
	})
}

// DefaultLimits builds job limits from config.
func DefaultLimits(c config.Limits, backfill bool) *taskv1.Limits {
	vp := c.VideoPolicy
	if backfill && c.BackfillVideoPolicy != "" {
		vp = c.BackfillVideoPolicy
	}
	return &taskv1.Limits{
		MaxAgeSeconds:       int64(c.MaxAgeDays) * 86400,
		MaxPosts:            c.MaxPosts,
		MaxDepth:            c.MaxDepth,
		IncludeComments:     c.IncludeComments,
		IncludeReplies:      c.IncludeReplies,
		IncludeMedia:        c.IncludeMedia,
		IncludeCommentMedia: c.IncludeCommentMedia,
		VideoPolicy:         ParseVideoPolicy(vp),
	}
}

// ParseVideoPolicy maps config strings to the enum.
func ParseVideoPolicy(s string) taskv1.VideoPolicy {
	switch strings.ToLower(s) {
	case "none":
		return taskv1.VideoPolicy_VIDEO_POLICY_NONE
	case "thumbnail":
		return taskv1.VideoPolicy_VIDEO_POLICY_THUMBNAIL
	case "hd":
		return taskv1.VideoPolicy_VIDEO_POLICY_HD
	default:
		return taskv1.VideoPolicy_VIDEO_POLICY_SD
	}
}

// NormalizeRef turns a page URL, vanity or numeric id into a canonical
// reference: "id:<n>" or "v:<lowercase vanity>".
func NormalizeRef(in string) (string, error) {
	s := strings.TrimSpace(in)
	if s == "" {
		return "", fmt.Errorf("empty page reference")
	}
	// Already canonical: still check it, since it becomes a URL path.
	if rest, ok := strings.CutPrefix(s, "id:"); ok {
		if ref, ok := idRef(rest); ok {
			return ref, nil
		}
		return "", fmt.Errorf("invalid page reference %q", in)
	}
	if rest, ok := strings.CutPrefix(s, "v:"); ok {
		if rest == "" || strings.Trim(rest, ".") == "" {
			return "", fmt.Errorf("invalid page reference %q", in)
		}
		for _, r := range rest {
			if !validVanityRune(r) {
				return "", fmt.Errorf("invalid page reference %q", in)
			}
		}
		return "v:" + strings.ToLower(rest), nil
	}
	if i := strings.Index(s, "facebook.com/"); i >= 0 {
		s = s[i+len("facebook.com/"):]
	} else if strings.Contains(s, "://") {
		if j := strings.Index(s[strings.Index(s, "://")+3:], "/"); j >= 0 {
			s = s[strings.Index(s, "://")+3+j+1:]
		}
	}
	if strings.HasPrefix(s, "profile.php") {
		if i := strings.Index(s, "id="); i >= 0 {
			id := s[i+3:]
			if j := strings.IndexAny(id, "&#/"); j >= 0 {
				id = id[:j]
			}
			if ref, ok := idRef(id); ok {
				return ref, nil
			}
		}
		return "", fmt.Errorf("invalid profile.php reference %q", in)
	}
	if strings.HasPrefix(s, "pages/") {
		// pages/<name>/<id>
		seg := strings.Split(strings.Trim(s, "/"), "/")
		if len(seg) >= 3 {
			if ref, ok := idRef(seg[2]); ok {
				return ref, nil
			}
		}
		return "", fmt.Errorf("invalid pages/ reference %q", in)
	}
	if j := strings.IndexAny(s, "/?#"); j >= 0 {
		s = s[:j]
	}
	if strings.Trim(s, ".") == "" {
		return "", fmt.Errorf("invalid page reference %q", in)
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		if ref, ok := idRef(s); ok {
			return ref, nil
		}
		return "", fmt.Errorf("invalid page reference %q", in)
	}
	for _, r := range s {
		if !validVanityRune(r) {
			return "", fmt.Errorf("invalid page reference %q", in)
		}
	}
	return "v:" + strings.ToLower(s), nil
}

// idRef is the canonical reference of a page id: positive, without leading
// zeros, so the same page always has the same reference.
func idRef(s string) (string, bool) {
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 {
		return "", false
	}
	return "id:" + strconv.FormatInt(id, 10), true
}

func validVanityRune(r rune) bool {
	return r == '.' || r == '-' || r == '_' || (r >= '0' && r <= '9') || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
}

// RefID returns the numeric id of an "id:<n>" reference, and 0 for any other.
func RefID(ref string) int64 {
	s, ok := strings.CutPrefix(ref, "id:")
	if !ok {
		return 0
	}
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 {
		return 0
	}
	return id
}

// RefPath returns the URL path for a normalised reference.
func RefPath(ref string) string {
	switch {
	case strings.HasPrefix(ref, "id:"):
		return "/" + strings.TrimPrefix(ref, "id:")
	case strings.HasPrefix(ref, "v:"):
		return "/" + strings.TrimPrefix(ref, "v:")
	}
	return "/" + ref
}

// MaxAgeCutoff returns the oldest post time a task accepts.
func MaxAgeCutoff(l *taskv1.Limits, now time.Time) time.Time {
	if l.GetMaxAgeSeconds() <= 0 {
		return time.Time{}
	}
	return now.Add(-time.Duration(l.MaxAgeSeconds) * time.Second)
}
