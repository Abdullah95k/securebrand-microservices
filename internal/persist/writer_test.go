package persist

import (
	"context"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/mentions"
	"github.com/abdullah95k/securebrand-microservices/internal/store"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

func obs(at time.Time, hash string) *fbv1.Observation {
	return &fbv1.Observation{ObservedAt: timestamppb.New(at), ContentHash: []byte(hash), EventId: hash}
}

func TestWriterUpsertsAndDedupes(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db}
	created := now.Add(-48 * time.Hour)
	cc := int64(10)
	post := func(at time.Time, hash string, reactions int64) *fbv1.Post {
		return &fbv1.Post{Obs: obs(at, hash), PostId: 1, PageId: 9, CreatedAt: timestamppb.New(created), Type: fbv1.PostType_POST_TYPE_PHOTO,
			Text: "hello #x", Hashtags: []string{"x"}, Reactions: &fbv1.Reactions{Total: reactions, ByType: map[string]int64{"like": reactions}},
			CommentCount: &cc, MediaIds: []string{"m1"}, TextRanges: []*fbv1.TextRange{{Offset: 6, Length: 2, EntityType: "Hashtag"}}}
	}
	// Two versions of the same post in one batch: the later observation wins.
	if err := w.Posts(ctx, []*fbv1.Post{post(now.Add(-time.Minute), "h1", 5), post(now, "h2", 7)}); err != nil {
		t.Fatal(err)
	}
	var reactions int64
	if err := db.QueryRow(ctx, "SELECT reaction_count FROM posts WHERE post_id = 1").Scan(&reactions); err != nil || reactions != 7 {
		t.Fatalf("reactions = %d, %v", reactions, err)
	}
	// Unchanged content: no rewrite, no new metrics row.
	if err := w.Posts(ctx, []*fbv1.Post{post(now.Add(time.Minute), "h2", 7)}); err != nil {
		t.Fatal(err)
	}
	var metricsRows int
	_ = db.QueryRow(ctx, "SELECT count(*) FROM post_metrics WHERE post_id = 1").Scan(&metricsRows)
	if metricsRows != 1 {
		t.Fatalf("metrics rows = %d, want 1", metricsRows)
	}
	// Changed engagement: one more metrics row.
	if err := w.Posts(ctx, []*fbv1.Post{post(now.Add(2*time.Minute), "h3", 9)}); err != nil {
		t.Fatal(err)
	}
	_ = db.QueryRow(ctx, "SELECT count(*) FROM post_metrics WHERE post_id = 1").Scan(&metricsRows)
	if metricsRows != 2 {
		t.Fatalf("metrics rows = %d, want 2", metricsRows)
	}

	// Comments + authors; a redacted row is never overwritten.
	pid := int64(100)
	cm := func(hash, text string) *fbv1.Comment {
		return &fbv1.Comment{Obs: obs(now, hash), CommentId: 100, PostId: 1, PageId: 9, PostCreatedAt: timestamppb.New(created),
			Text: text, CreatedAt: timestamppb.New(now), Author: &fbv1.Author{Id: "a1", Name: "Ana", AuthorKey: []byte("k1")},
			Reactions: &fbv1.Reactions{Total: 1}}
	}
	reply := &fbv1.Comment{Obs: obs(now, "r"), CommentId: 101, PostId: 1, PageId: 9, PostCreatedAt: timestamppb.New(created),
		Depth: 1, ParentCommentId: &pid, RootCommentId: &pid, Text: "reply", Author: &fbv1.Author{Id: "a2", AuthorKey: []byte("k2")}}
	if err := w.Comments(ctx, []*fbv1.Comment{cm("c1", "first"), reply}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE comments SET redacted = true, text = NULL WHERE comment_id = 100"); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{cm("c2", "rescraped")}); err != nil {
		t.Fatal(err)
	}
	var text *string
	_ = db.QueryRow(ctx, "SELECT text FROM comments WHERE comment_id = 100").Scan(&text)
	if text != nil {
		t.Fatalf("redacted comment was overwritten: %q", *text)
	}
	var authors int
	_ = db.QueryRow(ctx, "SELECT count(*) FROM comment_authors").Scan(&authors)
	if authors != 2 {
		t.Fatalf("authors = %d", authors)
	}

	// Page + schedule resolution.
	if _, err := db.Exec(ctx, "INSERT INTO page_schedule (page_ref, interval_seconds, next_run_at) VALUES ('v:brand', 3600, now())"); err != nil {
		t.Fatal(err)
	}
	f := int64(1000)
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now, "p"), PageId: 9, RequestedRef: "v:brand", Name: "Brand", FollowersCount: &f}}); err != nil {
		t.Fatal(err)
	}
	var resolved *int64
	_ = db.QueryRow(ctx, "SELECT page_id FROM page_schedule WHERE page_ref = 'v:brand'").Scan(&resolved)
	if resolved == nil || *resolved != 9 {
		t.Fatalf("schedule not resolved: %v", resolved)
	}

	// Media metadata keeps download state.
	m := &fbv1.Media{Obs: obs(now, "m"), MediaId: "6f1c1f7e-8d9b-5c2a-9e0f-3b1f6a7c2d11", FbMediaId: "fb1", Variant: "original",
		Kind: fbv1.MediaKind_MEDIA_KIND_PHOTO, OwnerType: "post", OwnerId: 1, PostId: 1, PageId: 9, SourceUrl: "https://x/1?oe=1"}
	if err := w.Media(ctx, []*fbv1.Media{m}); err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(ctx, "UPDATE media SET status = 'ready'")
	m.SourceUrl = "https://x/1?oe=2"
	if err := w.Media(ctx, []*fbv1.Media{m}); err != nil {
		t.Fatal(err)
	}
	var status, src string
	_ = db.QueryRow(ctx, "SELECT status, source_url FROM media").Scan(&status, &src)
	if status != "ready" || src != "https://x/1?oe=2" {
		t.Fatalf("media = %s %s", status, src)
	}

	// An old post creates its partition on demand.
	old := post(now, "old", 1)
	old.PostId, old.CreatedAt = 2, timestamppb.New(now.AddDate(-2, 0, 0))
	if err := w.Posts(ctx, []*fbv1.Post{old}); err != nil {
		t.Fatalf("on-demand partition: %v", err)
	}
}

// A post that only says a status changes nothing else of the stored one, and
// says it once. A read from before it was gone doesn't bring it back; a later
// one does, also with the content it had.
func TestPostStatusAlone(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db, Collect: &contract.Batch{}}
	created := timestamppb.New(now.Add(-72 * time.Hour))
	cc := int64(10)
	read := func(at time.Time) *fbv1.Post {
		return &fbv1.Post{Obs: obs(at, "h"), PostId: 1, PageId: 9, CreatedAt: created, Type: fbv1.PostType_POST_TYPE_PHOTO, Text: "hello",
			Reactions: &fbv1.Reactions{Total: 5}, CommentCount: &cc, MediaIds: []string{"m1"}, Status: fbv1.PostStatus_POST_STATUS_VISIBLE}
	}
	says := func(id int64, s fbv1.PostStatus, since time.Time) *fbv1.Post {
		return &fbv1.Post{Obs: obs(since, "s"+since.String()), PostId: 9, PageId: 9, CreatedAt: created, Status: s, StatusOnly: true, StatusSince: timestamppb.New(since), StatusPostId: id}
	}
	gone, visible := fbv1.PostStatus_POST_STATUS_UNAVAILABLE, fbv1.PostStatus_POST_STATUS_VISIBLE
	// row is all of the stored post but its status, and the counts' history.
	row := func() (rest, status string, since *time.Time) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT (to_jsonb(p) - 'status' - 'unavailable_at' - 'last_seen_at')::text || (SELECT count(*) FROM post_metrics)::text, status, unavailable_at
			FROM posts p WHERE post_id = 1`).Scan(&rest, &status, &since); err != nil {
			t.Fatal(err)
		}
		return rest, status, since
	}
	t0 := now.Add(-10 * time.Hour)
	hour := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Hour) }
	if err := w.Posts(ctx, []*fbv1.Post{read(t0)}); err != nil {
		t.Fatal(err)
	}
	before, _, _ := row()
	// A version that doesn't know such records (readPosts is all it has)
	// passes them over: it must not empty the post.
	if err := w.readPosts(ctx, []*fbv1.Post{says(1, gone, hour(1))}); err != nil {
		t.Fatal(err)
	}
	if rest, status, _ := row(); rest != before || status != "visible" {
		t.Errorf("an older version made of a status: %s %s", status, rest)
	}
	for _, c := range []struct {
		name  string
		batch []*fbv1.Post
		since time.Time // zero = visible
		news  int       // status events for the contract
	}{
		{"not stored", []*fbv1.Post{says(2, gone, hour(1))}, time.Time{}, 0},
		{"gone before it was last read", []*fbv1.Post{says(1, gone, hour(-1))}, time.Time{}, 0},
		{"read again later in the batch", []*fbv1.Post{says(1, gone, hour(1)), read(hour(2))}, time.Time{}, 0},
		{"gone", []*fbv1.Post{says(1, gone, hour(3))}, hour(3), 1},
		{"said again", []*fbv1.Post{says(1, gone, hour(4))}, hour(3), 0},
		{"a read from before", []*fbv1.Post{read(hour(2))}, hour(3), 0},
		{"an older visible", []*fbv1.Post{says(1, visible, hour(2))}, hour(3), 0},
		{"read again", []*fbv1.Post{read(hour(5))}, time.Time{}, 0},
		{"said visible too", []*fbv1.Post{says(1, visible, hour(5))}, time.Time{}, 0},
		{"gone again", []*fbv1.Post{says(1, gone, hour(6))}, hour(6), 1},
		{"visible", []*fbv1.Post{says(1, visible, hour(7))}, time.Time{}, 1},
	} {
		*w.Collect = contract.Batch{}
		if err := w.Posts(ctx, c.batch); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		rest, status, since := row()
		if rest != before {
			t.Errorf("%s: more than the status changed:\n%s\n%s", c.name, before, rest)
		}
		want := "visible"
		if !c.since.IsZero() {
			want = "unavailable"
		}
		if status != want || (since == nil) != c.since.IsZero() || since != nil && !since.Equal(c.since) {
			t.Errorf("%s: %s since %v, want %s since %v", c.name, status, since, want, c.since)
		}
		news := len(w.Collect.Returned)
		for _, p := range w.Collect.Returned {
			if p.StatusOnly || p.Text != "hello" || p.GetCommentCount() != 10 || p.Status != visible || !p.Obs.ObservedAt.AsTime().Equal(hour(7)) {
				t.Errorf("%s: a post that is back goes out whole: %v", c.name, p)
			}
		}
		for _, p := range w.Collect.Posts {
			if p.StatusOnly {
				news++
			}
		}
		if news != c.news {
			t.Errorf("%s: %d status events, want %d", c.name, news, c.news)
		}
		if c.name == "read again" && len(w.Collect.Posts) != 1 {
			t.Errorf("a post read again after it was gone is news: %v", w.Collect.Posts)
		}
	}
}

// TestCommentEditsDeletionsAndRestores follows one comment through an edit,
// a deletion (also replayed out of order) and a later sighting.
func TestCommentEditsDeletionsAndRestores(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db}
	created := timestamppb.New(now.Add(-72 * time.Hour))
	cm := func(at time.Time, hash, text string) *fbv1.Comment {
		return &fbv1.Comment{Obs: obs(at, hash), CommentId: 500, PostId: 5, PageId: 9, PostCreatedAt: created, Text: text,
			Author: &fbv1.Author{Id: "a1", AuthorKey: []byte("k1")}, Reactions: &fbv1.Reactions{Total: 1}}
	}
	deleted := func(at time.Time) *fbv1.Comment {
		return &fbv1.Comment{Obs: obs(at, "del"), CommentId: 500, PostId: 5, PageId: 9, PostCreatedAt: created,
			Status: fbv1.CommentStatus_COMMENT_STATUS_DELETED}
	}
	type row struct {
		Text      *string
		Status    string
		EditCount int
		EditedAt  *time.Time
		DeletedAt *time.Time
	}
	get := func() row {
		t.Helper()
		var r row
		if err := db.QueryRow(ctx, `SELECT text, status, edit_count, edited_at, deleted_at FROM comments WHERE comment_id = 500`).
			Scan(&r.Text, &r.Status, &r.EditCount, &r.EditedAt, &r.DeletedAt); err != nil {
			t.Fatal(err)
		}
		return r
	}
	t0 := now.Add(-10 * time.Hour)
	if err := w.Comments(ctx, []*fbv1.Comment{cm(t0, "v1", "first")}); err != nil {
		t.Fatal(err)
	}
	// Same text, more reactions: not an edit.
	again := cm(t0.Add(time.Hour), "v1b", "first")
	again.Reactions.Total = 3
	if err := w.Comments(ctx, []*fbv1.Comment{again}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.EditCount != 0 || r.EditedAt != nil || r.Status != "visible" {
		t.Fatalf("after a reaction change: %+v", r)
	}
	// New text: an edit.
	t2 := t0.Add(2 * time.Hour)
	if err := w.Comments(ctx, []*fbv1.Comment{cm(t2, "v2", "first, edited")}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.EditCount != 1 || r.EditedAt == nil || !r.EditedAt.Equal(t2) || *r.Text != "first, edited" {
		t.Fatalf("after an edit: %+v", r)
	}
	// An older observation replayed late changes nothing.
	if err := w.Comments(ctx, []*fbv1.Comment{cm(t0.Add(30*time.Minute), "v0", "stale text")}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.EditCount != 1 || *r.Text != "first, edited" {
		t.Fatalf("a stale observation was applied: %+v", r)
	}

	// Deleted: the content is kept.
	t3 := t0.Add(5 * time.Hour)
	if err := w.Comments(ctx, []*fbv1.Comment{deleted(t3)}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.Status != "deleted" || r.DeletedAt == nil || !r.DeletedAt.Equal(t3) || r.Text == nil {
		t.Fatalf("after the deletion: %+v", r)
	}
	// An observation from before the deletion does not restore it.
	if err := w.Comments(ctx, []*fbv1.Comment{cm(t3.Add(-time.Minute), "v2", "first, edited")}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.Status != "deleted" {
		t.Fatalf("an older sighting restored the comment: %+v", r)
	}
	// Seen again later, unchanged: visible again.
	t4 := t3.Add(time.Hour)
	if err := w.Comments(ctx, []*fbv1.Comment{cm(t4, "v2", "first, edited")}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.Status != "visible" || r.DeletedAt != nil || r.EditCount != 1 {
		t.Fatalf("after the re-sighting: %+v", r)
	}
	// The deletion replayed after the re-sighting changes nothing.
	if n, err := MarkDeleted(ctx, db, []*fbv1.Comment{deleted(t3)}); err != nil || n != 0 {
		t.Fatalf("replayed deletion: %d rows, %v", n, err)
	}
	if r := get(); r.Status != "visible" {
		t.Fatalf("a replayed deletion hid a newer sighting: %+v", r)
	}
	// A deletion and a later sighting in one batch: the later one wins.
	if err := w.Comments(ctx, []*fbv1.Comment{deleted(t4.Add(time.Hour)), cm(t4.Add(2*time.Hour), "v2", "first, edited")}); err != nil {
		t.Fatal(err)
	}
	if r := get(); r.Status != "visible" {
		t.Fatalf("batch with a deletion and a later sighting: %+v", r)
	}
	// A redacted comment is never marked deleted.
	if _, err := db.Exec(ctx, "UPDATE comments SET redacted = true, text = NULL WHERE comment_id = 500"); err != nil {
		t.Fatal(err)
	}
	if n, err := MarkDeleted(ctx, db, []*fbv1.Comment{deleted(now)}); err != nil || n != 0 {
		t.Fatalf("redacted comment marked deleted: %d, %v", n, err)
	}
}

// TestRestoreBringsBackRepliesDeletedWithTheComment: a comment seen again
// after a deletion makes the replies deleted with it (same deleted_at)
// visible again, but not a reply deleted on its own.
func TestRestoreBringsBackRepliesDeletedWithTheComment(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db}
	created := timestamppb.New(now.Add(-72 * time.Hour))
	root := int64(700)
	cm := func(id int64, depth int32, at time.Time, status fbv1.CommentStatus) *fbv1.Comment {
		c := &fbv1.Comment{Obs: obs(at, fmt.Sprintf("h%d", id)), CommentId: id, PostId: 7, PageId: 9, PostCreatedAt: created,
			Depth: depth, Text: fmt.Sprintf("comment %d", id), Status: status}
		if depth > 0 {
			c.ParentCommentId, c.RootCommentId = &root, &root
		}
		if status == fbv1.CommentStatus_COMMENT_STATUS_DELETED {
			c.Obs.ContentHash, c.Text = []byte("del"), ""
		}
		return c
	}
	t0 := now.Add(-5 * time.Hour)
	visible := fbv1.CommentStatus_COMMENT_STATUS_UNSPECIFIED
	deleted := fbv1.CommentStatus_COMMENT_STATUS_DELETED
	if err := w.Comments(ctx, []*fbv1.Comment{cm(700, 0, t0, visible), cm(701, 1, t0, visible), cm(702, 1, t0, visible), cm(703, 1, t0, visible)}); err != nil {
		t.Fatal(err)
	}
	// 703 was deleted on its own; then 700 with its replies.
	if _, err := MarkDeleted(ctx, db, []*fbv1.Comment{cm(703, 1, t0.Add(time.Hour), deleted)}); err != nil {
		t.Fatal(err)
	}
	t2 := t0.Add(2 * time.Hour)
	if _, err := MarkDeleted(ctx, db, []*fbv1.Comment{cm(700, 0, t2, deleted), cm(701, 1, t2, deleted), cm(702, 1, t2, deleted)}); err != nil {
		t.Fatal(err)
	}
	// 700 is seen again.
	if err := w.Comments(ctx, []*fbv1.Comment{cm(700, 0, t2.Add(time.Hour), visible)}); err != nil {
		t.Fatal(err)
	}
	want := map[int64]string{700: "visible", 701: "visible", 702: "visible", 703: "deleted"}
	for id, st := range want {
		var got string
		if err := db.QueryRow(ctx, `SELECT status FROM comments WHERE comment_id = $1`, id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != st {
			t.Fatalf("comment %d is %s, want %s", id, got, st)
		}
	}
}

// Data still in flight when an erasure ran never lands after it: posts,
// comments, media and profiles of a page erased before D-098 are dropped,
// and an erased author's new comments are stored with their text and
// photos under the author's replacement ID (D-098), without an author row.
// An erased person comes back under a new ID (D-127): their comments and
// posts go under the replacement by address name, or by picture and display
// name. And a later reading never puts an author back: the same comment,
// read the next day under a new code and nothing else of the person's, stays
// under the replacement; the code is not taken for theirs elsewhere.
func TestErasedPersonReadUnderANewID(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	key := []byte("secret")
	const rep = "fb:account:erased:0000000000000000000000000000abcd"
	const pic = "https://scontent-a.xx.example/v/t39.30808-1/one_n.jpg"
	for typ, k := range map[string][]byte{"handle": gdpr.HandleKey("Ahmad.Demo"), "picture": gdpr.PictureKey(key, pic, "Ahmad Demo"), "author": gdpr.AuthorKey(key, "pfbid0Known")} {
		if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ($1, encode($2, 'hex'), $3, -5)`, typ, k, rep); err != nil {
			t.Fatal(err)
		}
	}
	var sent contract.Batch
	w := &Writer{DB: db, HMACKey: key, Collect: &sent, Mentions: &mentions.Options{CommentAuthors: true}, MentionsMaxAge: 24 * time.Hour}
	created := timestamppb.New(now.Add(-time.Hour))
	comment := func(id int64, at time.Time, a *fbv1.Author) *fbv1.Comment {
		if a != nil {
			a.AuthorKey, a.Type = gdpr.AuthorKey(key, a.Id), "User"
		}
		return &fbv1.Comment{Obs: obs(at, fmt.Sprint(id, at)), CommentId: id, PostId: 80, PageId: 8, PostCreatedAt: created, CreatedAt: created, Text: "words", Author: a}
	}
	post := func(id int64, at time.Time, author, link string) *fbv1.Post {
		return &fbv1.Post{Obs: obs(at, fmt.Sprint("p", id, at)), PostId: id, PageId: 8, CreatedAt: created, Text: "words", AuthorId: author, AuthorName: "N", AuthorUrl: link,
			Coauthors: []*fbv1.Actor{{Id: "100000000000044", Type: "User", Name: "N", Url: "https://www.facebook.com/ahmad.demo"}, {Id: "9", Type: "Page", Name: "Kept"}}}
	}
	if err := w.Posts(ctx, []*fbv1.Post{post(80, now, "pfbid0ByName", "https://www.facebook.com/AhmadDemo"), post(81, now, "8", "https://www.facebook.com/ahmad.demo")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{
		comment(1, now, &fbv1.Author{Id: "pfbid0Known", Name: "Ahmad Demo"}),
		comment(2, now, &fbv1.Author{Id: "100000000000022", Name: "A", Url: "https://m.facebook.com/ahmaddemo"}),
		comment(3, now, &fbv1.Author{Id: "100000000000033", Name: "Ahmad Demo", Url: "https://www.facebook.com/new.name", AvatarUrl: pic + "?x=1"}),
		comment(4, now, &fbv1.Author{Id: "100000000000055", Name: "Someone Else", Url: "https://www.facebook.com/someone.else", AvatarUrl: pic}),
		comment(5, now, &fbv1.Author{Id: "8", Name: "Page", Url: "https://www.facebook.com/ahmad.demo"}),
	}); err != nil {
		t.Fatal(err)
	}
	is := func(when, want string) {
		t.Helper()
		var got string
		if err := db.QueryRow(ctx, `SELECT string_agg(comment_id || ' ' || coalesce(replace(author_id, $1, 'erased'), '-'), ', ' ORDER BY comment_id) FROM comments`, rep).Scan(&got); err != nil || got != want {
			t.Errorf("%s: comments by %q (%v), want %q", when, got, err, want)
		}
	}
	none := func(when string, sqls ...string) {
		t.Helper()
		for _, sql := range sqls {
			var n int
			if err := db.QueryRow(ctx, sql).Scan(&n); err != nil || n != 0 {
				t.Errorf("%s: %s = %d (%v)", when, sql, n, err)
			}
		}
	}
	const posts = `SELECT count(*) FROM posts WHERE coauthors->0 <> '{"id": "` + rep + `", "type": "User"}' OR coauthors->1->>'name' <> 'Kept'
		OR author_id <> CASE post_id WHEN 80 THEN '` + rep + `' ELSE '8' END OR (post_id = 80 AND coalesce(author_name, author_url) IS NOT NULL)`
	is("first reading", "1 erased, 2 erased, 3 erased, 4 100000000000055, 5 8")
	none("first reading", posts, `SELECT count(*) FROM comment_authors WHERE author_id NOT IN ('100000000000055', '8')`,
		`SELECT count(*) FROM mention_events WHERE coalesce(account_id, 0) IN (100000000000022, 100000000000033, 100000000000044) OR account_ref IN ('v:new.name', 'v:ahmad.demo', 'v:ahmaddemo')`)

	next := now.Add(24 * time.Hour)
	created = timestamppb.New(now.Add(-2 * time.Hour)) // Facebook gives the post another time (store.PostTimes)
	sent = contract.Batch{}
	c1, c2 := comment(1, next, &fbv1.Author{Id: "pfbid0Tomorrow", Name: "Changed", Url: "https://www.facebook.com/changed", AvatarUrl: pic[:40] + "/two_n.jpg"}), comment(2, next, nil)
	c1.Text = "edited"
	p80 := post(80, next, "pfbid0Tomorrow", "https://www.facebook.com/changed")
	if err := w.Posts(ctx, []*fbv1.Post{p80}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{c1, c2, comment(6, next, &fbv1.Author{Id: "pfbid0Tomorrow", Name: "Changed"}),
		{Obs: obs(next, "gone"), CommentId: 3, PostId: 80, PageId: 8, PostCreatedAt: created, Status: fbv1.CommentStatus_COMMENT_STATUS_DELETED}}); err != nil {
		t.Fatal(err)
	}
	is("the next day", "1 erased, 2 erased, 3 erased, 4 100000000000055, 5 8, 6 pfbid0Tomorrow")
	none("the next day", posts, `SELECT count(*) FROM comments WHERE comment_id = 1 AND text <> 'edited'`,
		`SELECT count(*) FROM comments WHERE comment_id = 1 AND author_key <> '\x`+hex.EncodeToString(gdpr.AuthorKey(key, "pfbid0Known"))+`'`,
		`SELECT count(*) FROM comment_authors WHERE author_id LIKE 'fb:account:erased:%'`)
	for _, c := range sent.Comments {
		if a := c.Author; c.CommentId <= 2 && (a.GetId() != rep || a.GetName()+a.GetUrl()+a.GetAvatarUrl() != "") || c.CommentId == 3 && a != nil {
			t.Errorf("sent to the contract: comment %d by %v", c.CommentId, a)
		}
	}
	if p := sent.Posts[0]; p.AuthorId != rep || p.AuthorName+p.AuthorUrl != "" {
		t.Errorf("sent to the contract: a post by %q", p.AuthorId)
	}
}

func TestSuppressedDataInFlight(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	var sent contract.Batch // what the unified contract's topics would carry
	w := &Writer{DB: db, Collect: &sent}
	created := timestamppb.New(now.Add(-time.Hour))
	erasedAuthor := []byte{0xab, 0xcd}
	f := int64(5)
	// Page 7 was erased: its row is left suppressed and stripped.
	const rep = "fb:account:erased:0000000000000000000000000000abcd"
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key) VALUES ('page', '7');
		INSERT INTO pages (page_id, status) VALUES (7, 'suppressed')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('author', 'abcd', $1, -5)`, rep); err != nil {
		t.Fatal(err)
	}

	if err := w.Posts(ctx, []*fbv1.Post{
		{Obs: obs(now, "p7"), PostId: 70, PageId: 7, CreatedAt: created, Text: "erased page"},
		{Obs: obs(now, "p8"), PostId: 80, PageId: 8, CreatedAt: created, Text: "kept"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{
		{Obs: obs(now, "c7"), CommentId: 700, PostId: 70, PageId: 7, PostCreatedAt: created, Text: "on an erased page",
			Author: &fbv1.Author{Id: "x", AuthorKey: []byte{1}}},
		{Obs: obs(now, "c8"), CommentId: 800, PostId: 80, PageId: 8, PostCreatedAt: created, Text: "by an erased author", Url: "u",
			TextRanges: []*fbv1.TextRange{{EntityType: "User", Name: "n"}}, Author: &fbv1.Author{Id: "erased", Name: "E", AuthorKey: erasedAuthor}},
		{Obs: obs(now, "c9"), CommentId: 801, PostId: 80, PageId: 8, PostCreatedAt: created, Text: "kept",
			Author: &fbv1.Author{Id: "y", Name: "Y", AuthorKey: []byte{2}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Media(ctx, []*fbv1.Media{
		{Obs: obs(now, "m7"), MediaId: "00000000-0000-0000-0000-000000000007", Variant: "orig", OwnerType: "post", PostId: 70, PageId: 7, SourceUrl: "https://cdn.example/7"},
		{Obs: obs(now, "m8"), MediaId: "00000000-0000-0000-0000-000000000008", Variant: "orig", OwnerType: "post", PostId: 80, PageId: 8, SourceUrl: "https://cdn.example/8"},
		{Obs: obs(now, "m9"), MediaId: "00000000-0000-0000-0000-000000000009", Variant: "orig", OwnerType: "comment", PostId: 80, PageId: 8,
			SourceUrl: "https://cdn.example/9", AuthorKey: erasedAuthor},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now, "pg7"), PageId: 7, Name: "Erased", FollowersCount: &f}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now, "pg7u"), PageId: 7, Status: fbv1.PageStatus_PAGE_STATUS_UNAVAILABLE}}); err != nil {
		t.Fatal(err)
	}
	// Page 6 was erased before its profile was ever stored.
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key) VALUES ('page', '6')`); err != nil {
		t.Fatal(err)
	}
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now, "pg6"), PageId: 6, Name: "Never stored", FollowersCount: &f}}); err != nil {
		t.Fatal(err)
	}

	for q, want := range map[string]int{
		`SELECT count(*) FROM posts WHERE page_id = 7`:                           0,
		`SELECT count(*) FROM posts WHERE page_id = 8`:                           1,
		`SELECT count(*) FROM comments WHERE page_id = 7`:                        0,
		`SELECT count(*) FROM comments WHERE comment_id = 801 AND text = 'kept'`: 1,
		`SELECT count(*) FROM comments WHERE comment_id = 800 AND NOT redacted AND text = 'by an erased author'
			AND author_id = '` + rep + `' AND author_key = '\xabcd'::bytea`: 1,
		`SELECT count(*) FROM comment_authors WHERE author_key = '\xabcd'::bytea`:                 0,
		`SELECT count(*) FROM comment_authors WHERE author_key = '\x02'::bytea`:                   1,
		`SELECT count(*) FROM media WHERE page_id = 7`:                                            0,
		`SELECT count(*) FROM media WHERE page_id = 8`:                                            2,
		`SELECT count(*) FROM pages WHERE page_id = 7 AND status = 'suppressed' AND name IS NULL`: 1,
		`SELECT count(*) FROM page_snapshots WHERE page_id = 7`:                                   0,
		`SELECT count(*) FROM pages WHERE page_id = 6`:                                            0,
		`SELECT count(*) FROM media WHERE media_id = '00000000-0000-0000-0000-000000000009'`:      1,
	} {
		var n int
		if err := db.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if n != want {
			t.Errorf("%s = %d, want %d", q, n, want)
		}
	}

	// Nothing of an erased page reaches the contract's topics, and an
	// erased author's comment goes with its text, under the replacement.
	if len(sent.Pages) != 0 || len(sent.Posts) != 1 || sent.Posts[0].PostId != 80 || len(sent.Comments) != 2 {
		t.Fatalf("collected: %d pages, %d posts, %d comments", len(sent.Pages), len(sent.Posts), len(sent.Comments))
	}
	for _, c := range sent.Comments {
		evs := contract.Comment(c, contract.Meta{Collector: "fbs", CollectorVersion: "test"})
		cm := evs[0].Msg.(*contentv1.Comment)
		if c.CommentId == 800 && (cm.Author.GetHidden() || cm.Author.GetAccount().GetId() != rep ||
			cm.Author.GetAccount().GetDisplayName() != "" || cm.Text.GetText() != "by an erased author") {
			t.Errorf("an erased author's comment carries %+v", cm)
		}
		if c.CommentId == 801 && cm.Author.GetAccount().GetId() != "fb:account:y" {
			t.Errorf("kept comment's author: %+v", cm.Author)
		}
	}
}

// A NUL character (valid UTF-8, which Postgres can't store) and a missing
// metrics or snapshot partition never fail a batch; a record Postgres still
// refuses is skipped by itself, and the rest of its batch is written.
func TestBatchesThatPostgresWouldRefuse(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	// Posts and comments partitions only: no post_metrics nor page_snapshots.
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(ctx, db, table, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	w := &Writer{DB: db}
	created := timestamppb.New(now.Add(-time.Hour))
	cc := int64(3)
	nul := "bad\x00text"
	if err := w.Posts(ctx, []*fbv1.Post{{Obs: obs(now, "p1"), PostId: 1, PageId: 9, CreatedAt: created, Text: nul,
		Hashtags: []string{nul}, TextRanges: []*fbv1.TextRange{{EntityType: "User", Name: nul}}, CommentCount: &cc,
		Reactions: &fbv1.Reactions{Total: 2, ByType: map[string]int64{"like": 2}}, ExtraJson: `{"k":"a\u0000b"}`}}); err != nil {
		t.Fatalf("posts: %v", err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{{Obs: obs(now, "c1"), CommentId: 10, PostId: 1, PageId: 9, PostCreatedAt: created,
		Text: nul, Author: &fbv1.Author{Id: "a", Name: nul, AuthorKey: []byte{1}}}}); err != nil {
		t.Fatalf("comments: %v", err)
	}
	f := int64(5)
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now, "pg"), PageId: 9, Name: nul, FollowersCount: &f}}); err != nil {
		t.Fatalf("pages: %v", err)
	}
	for q, want := range map[string]int{
		`SELECT count(*) FROM posts WHERE text = 'badtext' AND hashtags = '{badtext}' AND extra->>'k' = 'ab'
			AND text_ranges->0->>'name' = 'badtext'`: 1,
		`SELECT count(*) FROM comments WHERE text = 'badtext'`:        1,
		`SELECT count(*) FROM comment_authors WHERE name = 'badtext'`: 1,
		`SELECT count(*) FROM pages WHERE name = 'badtext'`:           1,
	} {
		var n int
		if err := db.QueryRow(ctx, q).Scan(&n); err != nil || n != want {
			t.Errorf("%s = %d (%v), want %d", q, n, err, want)
		}
	}

	// A record Postgres refuses for its data (here a trigger raises 22023 for
	// post 666) is skipped by itself; a media id that isn't a UUID is
	// dropped before writing.
	if _, err := db.Exec(ctx, `CREATE FUNCTION refuse_666() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.post_id >= 666 THEN RAISE EXCEPTION 'refused' USING ERRCODE = '22023'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER refuse_666 BEFORE INSERT ON posts FOR EACH ROW EXECUTE FUNCTION refuse_666()`); err != nil {
		t.Fatal(err)
	}
	c := &Consumer{w: w, prefix: "t."}
	rec := func(topic string, m proto.Message) *kgo.Record {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Topic: "t." + topic, Value: b}
	}
	recs := []*kgo.Record{
		rec(topics.Media, &fbv1.Media{Obs: obs(now, "m"), MediaId: "not-a-uuid", Variant: "orig", OwnerType: "post", PostId: 1, PageId: 9}),
		rec(topics.Post, &fbv1.Post{Obs: obs(now, "p666"), PostId: 666, PageId: 9, CreatedAt: created, Text: "refused"}),
		rec(topics.Post, &fbv1.Post{Obs: obs(now, "p2"), PostId: 2, PageId: 9, CreatedAt: created, Text: "kept"}),
		rec(topics.Media, &fbv1.Media{Obs: obs(now, "m2"), MediaId: "00000000-0000-0000-0000-000000000002", Variant: "orig", OwnerType: "post", PostId: 2, PageId: 9}),
	}
	if err := c.flushSkipping(ctx, recs); err != nil {
		t.Fatalf("flushSkipping: %v", err)
	}
	var posts, media int
	_ = db.QueryRow(ctx, `SELECT count(*) FROM posts WHERE post_id IN (2, 666)`).Scan(&posts)
	_ = db.QueryRow(ctx, `SELECT count(*) FROM media`).Scan(&media)
	if posts != 1 || media != 1 {
		t.Fatalf("after skipping the refused record: %d posts, %d media", posts, media)
	}

	// More refused records than a bad one or two: a systematic error. The
	// batch fails (and is retried, stalling) instead of being dropped.
	var many []*kgo.Record
	for id := int64(667); id < 667+maxRefused+1; id++ {
		many = append(many, rec(topics.Post, &fbv1.Post{Obs: obs(now, "m"), PostId: id, PageId: 9, CreatedAt: created}))
	}
	if err := c.flushSkipping(ctx, many); err == nil {
		t.Fatal("a whole batch of refused records was skipped")
	}
}

// Comments of a post older than comments retention are not written: their
// partition would be created only for retention to drop it again.
func TestCommentsPastRetentionAreNotWritten(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC()
	old, recent := now.AddDate(0, 0, -400), now.Add(-time.Hour)
	for _, at := range []time.Time{old, recent} {
		if err := store.EnsurePartitionFor(ctx, db, "comments", at); err != nil {
			t.Fatal(err)
		}
	}
	w := &Writer{DB: db, CommentsRetention: 365 * 24 * time.Hour}
	if err := w.Comments(ctx, []*fbv1.Comment{
		{Obs: obs(now, "a"), CommentId: 1, PostId: 1, PageId: 9, PostCreatedAt: timestamppb.New(old), Text: "old post"},
		{Obs: obs(now, "b"), CommentId: 2, PostId: 2, PageId: 9, PostCreatedAt: timestamppb.New(recent), Text: "recent post"},
	}); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	rows, _ := db.Query(ctx, `SELECT comment_id FROM comments`)
	for rows.Next() {
		var id int64
		_ = rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) != 1 || ids[0] != 2 {
		t.Fatalf("comments stored: %v, want only the recent post's", ids)
	}
}

// A vanity moves to the page that holds it now, instead of failing the
// unique index; a record that breaks a constraint (a post without its
// observation has no content hash) is skipped like a refused value; and a
// record that doesn't decode is not written as far as it decoded.
func TestRecordsThatBreakConstraints(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if err := store.EnsurePartitionFor(ctx, db, "posts", now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db}
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now.Add(-time.Hour), "a"), PageId: 1, Vanity: "acme", Name: "A"}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now, "b"), PageId: 2, Vanity: "Acme", Name: "B"}}); err != nil {
		t.Fatalf("a page taking another page's vanity: %v", err)
	}
	// A stale record of page 1 with the vanity (a redelivery) doesn't take
	// it back.
	if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(now.Add(-2*time.Hour), "a0"), PageId: 1, Vanity: "acme", Name: "A"}}); err != nil {
		t.Fatalf("a stale record: %v", err)
	}
	var holder int64
	if err := db.QueryRow(ctx, `SELECT page_id FROM pages WHERE lower(vanity) = 'acme'`).Scan(&holder); err != nil || holder != 2 {
		t.Fatalf("vanity held by %d (%v), want page 2", holder, err)
	}

	c := &Consumer{w: w, prefix: "t."}
	created := timestamppb.New(now.Add(-time.Hour))
	rec := func(m proto.Message) *kgo.Record {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Topic: "t." + topics.Post, Value: b}
	}
	truncated := rec(&fbv1.Post{Obs: obs(now, "t"), PostId: 7, PageId: 9, CreatedAt: created, Text: "a text cut short in transit"})
	truncated.Value = truncated.Value[:len(truncated.Value)-5]
	recs := []*kgo.Record{
		rec(&fbv1.Post{PostId: 5, PageId: 9, CreatedAt: created, Text: "no observation"}),
		rec(&fbv1.Post{Obs: obs(now, "k"), PostId: 6, PageId: 9, CreatedAt: created, Text: "kept"}),
		truncated,
	}
	if err := c.flushSkipping(ctx, recs); err != nil {
		t.Fatalf("flushSkipping: %v", err)
	}
	var ids []int64
	rows, _ := db.Query(ctx, `SELECT post_id FROM posts ORDER BY 1`)
	for rows.Next() {
		var id int64
		_ = rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	if len(ids) != 1 || ids[0] != 6 {
		t.Fatalf("posts stored: %v, want only the decodable one with its observation", ids)
	}
}

// Mentions of an erased author in comments and posts written after the
// erasure (crawlers learn of it up to a minute late) are cleared; other
// people's stay.
func TestErasedAuthorsMentionsAreNotWritten(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	for _, table := range []string{"posts", "comments"} {
		if err := store.EnsurePartitionFor(ctx, db, table, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	key := []byte("secret")
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key) VALUES ('author', $1)`,
		hex.EncodeToString(gdpr.AuthorKey(key, "100001"))); err != nil {
		t.Fatal(err)
	}
	mentions := func() []*fbv1.TextRange {
		return []*fbv1.TextRange{{EntityType: "User", EntityId: "100001", Name: "Erased", Url: "u1"},
			{EntityType: "User", EntityId: "100002", Name: "Kept", Url: "u2"}}
	}
	w := &Writer{DB: db, HMACKey: key}
	created := timestamppb.New(now.Add(-time.Hour))
	if err := w.Posts(ctx, []*fbv1.Post{{Obs: obs(now, "p"), PostId: 1, PageId: 9, CreatedAt: created, TextRanges: mentions()}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{{Obs: obs(now, "c"), CommentId: 2, PostId: 1, PageId: 9, PostCreatedAt: created,
		Text: "Erased Kept", TextRanges: mentions(), Author: &fbv1.Author{Id: "100003", AuthorKey: gdpr.AuthorKey(key, "100003")}}}); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"posts", "comments"} {
		var erased, kept string
		if err := db.QueryRow(ctx, `SELECT coalesce(text_ranges->0->>'entity_id', '') || coalesce(text_ranges->0->>'name', ''),
			text_ranges->1->>'entity_id' FROM `+table).Scan(&erased, &kept); err != nil {
			t.Fatal(err)
		}
		if erased != "" || kept != "100002" {
			t.Errorf("%s: erased mention %q, other %q", table, erased, kept)
		}
	}
}

// Mentions are recorded once per post or comment, when it is first stored:
// a later scrape of the same items records nothing again. Comment authors
// count only with the switch on; erased people and pages are never
// recorded (an erased author's comment is kept, D-098, and its links to
// others count); old items are left out.
func TestMentionsRecordedOncePerNewItem(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	key := []byte("secret")
	// An erased person (by id), an erased person's vanity, an erased page.
	for _, s := range [][2]string{
		{"author", hex.EncodeToString(gdpr.AuthorKey(key, "100000000000666"))},
		{"author", hex.EncodeToString(gdpr.RefKey(key, "v:erased.vanity"))},
		{"page", "100064000000777"},
	} {
		if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key) VALUES ($1, $2)`, s[0], s[1]); err != nil {
			t.Fatal(err)
		}
	}
	w := &Writer{DB: db, HMACKey: key, Mentions: &mentions.Options{CommentAuthors: true}, MentionsMaxAge: 180 * 24 * time.Hour}
	created := now.Add(-time.Hour)
	post := &fbv1.Post{Obs: obs(now, "p1"), PostId: 1, PageId: 9, CreatedAt: timestamppb.New(created),
		Text:          "facebook.com/linked.page facebook.com/erased.vanity facebook.com/100064000000777",
		SharedOwnerId: "100064000000888", SharedOwnerType: "Page"}
	oldPost := &fbv1.Post{Obs: obs(now, "p2"), PostId: 2, PageId: 9, CreatedAt: timestamppb.New(now.AddDate(0, 0, -200)),
		Text: "facebook.com/too.old.page"}
	cm := func(id int64, author, text string) *fbv1.Comment {
		return &fbv1.Comment{Obs: obs(now, fmt.Sprint(id)), CommentId: id, PostId: 1, PageId: 9, PostCreatedAt: timestamppb.New(created),
			CreatedAt: timestamppb.New(now), Text: text, Author: &fbv1.Author{Id: author, Type: "User", AuthorKey: gdpr.AuthorKey(key, author)}}
	}
	comments := []*fbv1.Comment{
		cm(10, "100000000000111", "hello facebook.com/linked.page"),
		cm(11, "100000000000666", "an erased author's comment facebook.com/some.page"),
		cm(12, "100000000000222", "nothing"),
	}
	count := func(q string, args ...any) int {
		t.Helper()
		var n int
		if err := db.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	write := func() {
		t.Helper()
		if err := w.Posts(ctx, []*fbv1.Post{post, oldPost}); err != nil {
			t.Fatal(err)
		}
		if err := w.Comments(ctx, comments); err != nil {
			t.Fatal(err)
		}
	}
	write()
	got := map[string]int{}
	rows, _ := db.Query(ctx, `SELECT account_ref || '/' || via || '/' || coalesce(comment_id, 0), count(*) FROM mention_events GROUP BY 1`)
	for rows.Next() {
		var k string
		var n int
		_ = rows.Scan(&k, &n)
		got[k] = n
	}
	rows.Close()
	want := map[string]int{
		"v:linked.page/link/0": 1, "id:100064000000888/share/0": 1,
		"v:linked.page/link/10": 1, "id:100000000000111/author/10": 1,
		"id:100000000000222/author/12": 1, "v:some.page/link/11": 1,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events\n got %v\nwant %v", got, want)
	}
	// The same items again (a later scrape, a redelivered batch): nothing
	// new, even with other content.
	post.Obs, comments[0].Obs = obs(now.Add(time.Minute), "p1b"), obs(now.Add(time.Minute), "c10b")
	comments[0].Text = "edited facebook.com/another.page"
	write()
	if n := count(`SELECT count(*) FROM mention_events`); n != 6 {
		t.Fatalf("%d events after the second scrape", n)
	}
	// Without the switch, a new comment's author is no mention.
	w.Mentions.CommentAuthors = false
	comments = []*fbv1.Comment{cm(13, "100000000000333", "hi")}
	write()
	if n := count(`SELECT count(*) FROM mention_events WHERE comment_id = 13`); n != 0 {
		t.Fatalf("author recorded with the switch off: %d", n)
	}
	// Off: nothing at all.
	w.Mentions = nil
	comments = []*fbv1.Comment{cm(14, "100000000000444", "facebook.com/linked.page")}
	write()
	if n := count(`SELECT count(*) FROM mention_events WHERE comment_id = 14`); n != 0 {
		t.Fatalf("recorded while off: %d", n)
	}
}

// A page's kind is stored with its profile and given to the
// checked-accounts list (mentions); a read that can't tell keeps it.
func TestPageKindReachesCheckedAccounts(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	w := &Writer{DB: db}
	const id = 100064000000777
	if _, err := db.Exec(ctx, `INSERT INTO checked_accounts (account_ref, account_id, kind, source, status, first_seen_at, last_seen_at)
		VALUES ('v:some.brand', $1, 'unknown', 'mention', 'public', now(), now())`, id); err != nil {
		t.Fatal(err)
	}
	kinds := func() (page, account string) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT (SELECT kind FROM pages WHERE page_id = $1), (SELECT kind FROM checked_accounts WHERE account_id = $1)`,
			id).Scan(&page, &account); err != nil {
			t.Fatal(err)
		}
		return page, account
	}
	write := func(at time.Time, kind string) {
		t.Helper()
		if err := w.Pages(ctx, []*fbv1.Page{{Obs: obs(at, "k"+kind), PageId: id, Name: "Some Brand", Kind: kind}}); err != nil {
			t.Fatal(err)
		}
	}
	write(now, "")
	if p, a := kinds(); p != "unknown" || a != "unknown" {
		t.Fatalf("no kind read: page %q, account %q", p, a)
	}
	write(now.Add(time.Minute), "page")
	if p, a := kinds(); p != "page" || a != "page" {
		t.Fatalf("page read: page %q, account %q", p, a)
	}
	write(now.Add(2*time.Minute), "unknown")
	if p, a := kinds(); p != "page" || a != "page" {
		t.Fatalf("a read that can't tell changed it: page %q, account %q", p, a)
	}
	write(now.Add(3*time.Minute), "profile")
	if p, a := kinds(); p != "profile" || a != "profile" {
		t.Fatalf("person read: page %q, account %q", p, a)
	}
}

// A post's captions are read once (D-056): a later read without them keeps
// what is stored.
func TestCaptionsAreKept(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 1, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db}
	created := timestamppb.New(now.Add(-time.Hour))
	with := &fbv1.Post{Obs: obs(now, "a"), PostId: 77, PageId: 7, CreatedAt: created, Type: fbv1.PostType_POST_TYPE_VIDEO,
		Captions: []*fbv1.CaptionTrack{{Locale: "ar_AR", Text: "Synthetic line", Source: "auto"}}, CaptionsState: "fetched"}
	if err := w.Posts(ctx, []*fbv1.Post{with}); err != nil {
		t.Fatal(err)
	}
	without := &fbv1.Post{Obs: obs(now.Add(time.Minute), "b"), PostId: 77, PageId: 7, CreatedAt: created, Type: fbv1.PostType_POST_TYPE_VIDEO}
	if err := w.Posts(ctx, []*fbv1.Post{without}); err != nil {
		t.Fatal(err)
	}
	var state string
	var text string
	if err := db.QueryRow(ctx, `SELECT captions_state, captions->0->>'text' FROM posts WHERE post_id = 77`).Scan(&state, &text); err != nil {
		t.Fatal(err)
	}
	if state != "fetched" || text != "Synthetic line" {
		t.Fatalf("after a read without captions: %q %q", state, text)
	}
}

// A page's Iraq relevance is stored with it and follows each new read.
// Synthetic numbers only.
func TestPageRelevanceStored(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	w := &Writer{DB: db}
	const id = 100064000000778
	read := func(at time.Time, p *fbv1.Page) (score *float64, rules []string) {
		t.Helper()
		p.Obs, p.PageId = obs(at, p.Name), id
		if err := w.Pages(ctx, []*fbv1.Page{p}); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRow(ctx, `SELECT relevance_score, relevance_rules FROM pages WHERE page_id = $1`, id).Scan(&score, &rules); err != nil {
			t.Fatal(err)
		}
		return score, rules
	}
	s, r := read(now, &fbv1.Page{Name: "Shop Basra", Contact: map[string]string{"phone": "07701234567"}})
	if s == nil || *s < 3 || len(r) != 2 {
		t.Fatalf("Iraqi page: %v %v", s, r)
	}
	s, r = read(now.Add(time.Minute), &fbv1.Page{Name: "Shop"})
	if s == nil || *s != 0 || len(r) != 0 {
		t.Fatalf("after a read with nothing Iraqi: %v %v", s, r)
	}
}

// Who comments on an Iraqi post is checked first, whatever the comment
// says: the comment's mention events take the post's relevance, and an
// edit that drops the Iraqi text lowers it for the comments after.
// Synthetic accounts only.
func TestCommentersOnIraqiPostsRankHigher(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	key := []byte("secret")
	w := &Writer{DB: db, HMACKey: key, Mentions: &mentions.Options{CommentAuthors: true}, MentionsMaxAge: 180 * 24 * time.Hour}
	created := now.Add(-time.Hour)
	post := &fbv1.Post{Obs: obs(now, "p1"), PostId: 1, PageId: 9, CreatedAt: timestamppb.New(created), Text: "مهرجان التمور في البصرة اليوم"}
	cm := func(id int64, author string) *fbv1.Comment {
		return &fbv1.Comment{Obs: obs(now, fmt.Sprint(id)), CommentId: id, PostId: 1, PageId: 9, PostCreatedAt: timestamppb.New(created),
			CreatedAt: timestamppb.New(now), Text: "nice", Author: &fbv1.Author{Id: author, Type: "User", AuthorKey: gdpr.AuthorKey(key, author)}}
	}
	rel := func(commentID int64) float64 {
		t.Helper()
		var r float64
		if err := db.QueryRow(ctx, `SELECT relevance FROM mention_events WHERE comment_id = $1`, commentID).Scan(&r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	if err := w.Posts(ctx, []*fbv1.Post{post}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{cm(10, "100000000000111")}); err != nil {
		t.Fatal(err)
	}
	if r := rel(10); r < 2 {
		t.Fatalf("a commenter on an Iraqi post: relevance %v", r)
	}
	post.Obs, post.Text = obs(now.Add(time.Minute), "p1b"), "date festival today"
	if err := w.Posts(ctx, []*fbv1.Post{post}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{cm(11, "100000000000222")}); err != nil {
		t.Fatal(err)
	}
	if r := rel(11); r != 0 {
		t.Fatalf("after the edit: relevance %v", r)
	}
}

// What an older crawler filed as a post under its page's own number (an
// account read as a post), and the comments on it, are neither stored nor
// sent: they would keep the account's number through its erasure.
func TestAccountsFiledAsPostsAreNotWritten(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	const page = int64(100064000000777)
	created := timestamppb.New(now.Add(-time.Hour))
	var live contract.Batch
	w := &Writer{DB: db, Collect: &live}
	if err := w.Posts(ctx, []*fbv1.Post{
		{Obs: obs(now, "a"), PostId: page, PageId: page, CreatedAt: created, Text: "the account"},
		{Obs: obs(now, "b"), PostId: 31, PageId: page, CreatedAt: created, Text: "a post"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Comments(ctx, []*fbv1.Comment{
		{Obs: obs(now, "c"), CommentId: 70, PostId: page, PageId: page, PostCreatedAt: created, Text: "on the account"},
		{Obs: obs(now, "d"), CommentId: 71, PostId: 31, PageId: page, PostCreatedAt: created, Text: "on the post"},
	}); err != nil {
		t.Fatal(err)
	}
	var posts, index, metrics, comments int
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM posts), (SELECT count(*) FROM post_index), (SELECT count(*) FROM post_metrics),
		(SELECT count(*) FROM comments)`).Scan(&posts, &index, &metrics, &comments); err != nil {
		t.Fatal(err)
	}
	if posts != 1 || index != 1 || metrics != 1 || comments != 1 {
		t.Errorf("stored %d posts, %d index rows, %d metrics, %d comments; want 1 of each", posts, index, metrics, comments)
	}
	if len(live.Posts) != 1 || live.Posts[0].PostId != 31 || len(live.Comments) != 1 || live.Comments[0].CommentId != 71 {
		t.Errorf("sent on: posts %v comments %v", live.Posts, live.Comments)
	}
}

// Two posts of a page were filed under its number: each comment follows the
// post of its time, and what names only the number (counts, media) waits
// until one post is left under it. A post never stored here, or of an erased
// page, moves nothing.
func TestRefilingTellsPostsOfOnePageApart(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := store.EnsurePartitions(ctx, db, now, store.PartitionWindow{MonthsBack: 2, MonthsAhead: 1, DaysBack: 1, DaysAhead: 1}); err != nil {
		t.Fatal(err)
	}
	const page = int64(100064000000777)
	at := []time.Time{now.Add(-3 * time.Hour), now.Add(-2 * time.Hour), now.Add(-time.Hour)}
	if _, err := db.Exec(ctx, `INSERT INTO posts (post_created_at, post_id, page_id, post_type, content_hash, first_seen_at, last_seen_at, captions, captions_state)
		SELECT c, $2, $2, 'status', '\x01', now(), now(), '[{"text":"kept"}]', 'fetched' FROM unnest($1::timestamptz[]) c`, at[:2], page); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO post_index (post_id, page_id, post_created_at) VALUES ($1, $1, $2)`,
		`INSERT INTO comments (post_created_at, post_id, comment_id, page_id, depth, text, content_hash, first_seen_at, last_seen_at)
			VALUES ($2, $1, 70, $1, 0, 'on the first', '\x01', now(), now()), ($2::timestamptz + interval '1 hour', $1, 71, $1, 0, 'on the second', '\x01', now(), now())`,
		`INSERT INTO media (media_id, fb_media_id, variant, kind, owner_type, owner_id, post_id, page_id, status, discovered_at)
			VALUES (gen_random_uuid(), 'f', 'orig', 'photo', 'post', $1, $1, $1, 'discovered', $2)`,
	} {
		if _, err := db.Exec(ctx, q, page, at[0]); err != nil {
			t.Fatal(err)
		}
	}
	read := func(id int64, created time.Time) contract.Refiled {
		t.Helper()
		var live contract.Batch
		w := &Writer{DB: db, Collect: &live}
		if err := w.Posts(ctx, []*fbv1.Post{{Obs: obs(now, "again"), PostId: id, PageId: page, CreatedAt: timestamppb.New(created), RefiledFromPage: true}}); err != nil {
			t.Fatal(err)
		}
		if len(live.Refiled) != 1 {
			t.Fatalf("post %d: refiled %+v", id, live.Refiled)
		}
		return live.Refiled[0]
	}
	where := func(q string, args ...any) (post int64) {
		t.Helper()
		if err := db.QueryRow(ctx, q, args...).Scan(&post); err != nil {
			t.Fatal(err)
		}
		return post
	}
	if r := read(5551, at[2]); r.Moved || len(r.Comments) != 0 {
		t.Errorf("a post never stored moved %+v", r)
	}
	if r := read(5552, at[0]); !r.Moved || len(r.Comments) != 1 || r.Comments[0] != 70 {
		t.Errorf("first: %+v", r)
	}
	if c, m := where(`SELECT post_id FROM comments WHERE comment_id = 71`), where(`SELECT post_id FROM media`); c != page || m != page {
		t.Errorf("moved with the first post: the second's comment to %d, media to %d", c, m)
	}
	if r := read(5553, at[1]); !r.Moved || len(r.Comments) != 1 || r.Comments[0] != 71 {
		t.Errorf("second: %+v", r)
	}
	if c, m := where(`SELECT post_id FROM comments WHERE comment_id = 70`), where(`SELECT post_id FROM media WHERE owner_id = post_id`); c != 5552 || m != 5553 {
		t.Errorf("the first's comment is under %d, media under %d", c, m)
	}
	if n := where(`SELECT count(*) FROM posts WHERE post_id = $1`, page); n != 0 {
		t.Errorf("%d posts left under the page's number", n)
	}
	if n := where(`SELECT count(*) FROM posts WHERE captions IS NOT NULL AND captions_state = 'fetched'`); n != 2 {
		t.Errorf("captions kept on %d posts, want 2", n)
	}
}
