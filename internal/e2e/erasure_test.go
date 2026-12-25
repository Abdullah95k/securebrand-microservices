package e2e

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/api"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/fakefb"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Facebook gives a commenter a new ID almost every day (D-127). An erased
// person's comments, read again the next day, stay under the replacement
// from the crawler on: one read under a new code and nothing else of the
// person's; one under a new code with the address name of the request; and
// one written since, with the same picture and display name.
func TestErasedPersonReadTheNextDay(t *testing.T) {
	s := Start(t, Options{Spec: fakefb.Spec{Seed: 11, Pages: 1, PostsPerPage: 3, PostSpacing: 20 * time.Hour, MaxComments: 40, ReplyProbability: 0.2, MaxReplies: 4}})
	ctx := context.Background()
	key := s.Key(t, api.ScopeJobsWrite, api.ScopeDataRead)
	page := s.Fake.World.Pages()[0]
	if j := s.runJob(t, key, page.Vanity, "full"); j.Status != "completed" {
		t.Fatalf("job = %+v", j)
	}
	var person string
	var comments []int64
	if err := s.DB.QueryRow(ctx, `SELECT author_id, array_agg(comment_id) FROM comments WHERE NOT is_op AND author_id <> $1
		GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT 1`, strconv.FormatInt(page.ID, 10)).Scan(&person, &comments); err != nil || len(comments) < 2 {
		t.Fatalf("%d comments by one person (%v)", len(comments), err)
	}

	rep := gdpr.NewReplacement()
	b, err := proto.Marshal(&lifecyclev1.Erasure{EventId: uuid.NewString(), RequestId: "er-1", Platform: "fb",
		SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, SubjectId: "fb:account:" + person, OwnerOrderRef: "D-098/r1",
		RequestedAt: timestamppb.Now(), Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA, ReplacementId: rep,
		SubjectHandleSha256: contracts.FacebookHandleSHA256("Synthetic.Person")})
	if err != nil {
		t.Fatal(err)
	}
	l := &gdpr.Lifecycle{DB: s.DB, HMACKey: []byte(s.Cfg.Privacy.AuthorHMACKey), Mode: gdpr.ModeApply, Production: true}
	if err := l.Handle(ctx, &kgo.Record{Value: b, Timestamp: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Eraser.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM comments WHERE author_id = $1`, rep); n != len(comments) {
		t.Fatalf("%d of %d comments under the replacement", n, len(comments))
	}
	if err := s.Crawler.Suppression.Load(ctx); err != nil {
		t.Fatal(err)
	}

	// The next day.
	w := s.Fake.World
	post := page.Posts[0]
	if err := w.AddComments(post.ID, 1); err != nil {
		t.Fatal(err)
	}
	written := post.Comments[len(post.Comments)-1].ID
	var was fakefb.Author
	for id, f := range map[int64]func(*fakefb.Author){
		comments[0]: func(a *fakefb.Author) {
			was = *a
			*a = fakefb.Author{ID: a.ID, Code: "pfbid0Tomorrow", Name: "Zz Tomorrow", Vanity: "zz.tomorrow", Picture: "zz_tomorrow.jpg"}
		},
		comments[1]: func(a *fakefb.Author) {
			*a = fakefb.Author{ID: a.ID, Code: "pfbid0ByName", Name: "Zz Name", Vanity: "https://www.facebook.com/SyntheticPerson", Picture: "zz_name.jpg"}
		},
	} {
		if err := w.ChangeAuthor(id, f); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.ChangeAuthor(written, func(a *fakefb.Author) {
		*a = fakefb.Author{ID: was.ID, Code: "pfbid0ByPicture", Name: was.Name, Vanity: "zz.picture"}
	}); err != nil {
		t.Fatal(err)
	}
	from := time.Now()
	if j := s.runJob(t, key, page.Vanity, "full"); j.Status != "completed" {
		t.Fatalf("job = %+v", j)
	}
	mine := map[int64]bool{written: true}
	for _, id := range comments {
		mine[id] = true
	}
	waitFor(t, "the new comment", 30*time.Second, func() bool {
		return count(t, s, `SELECT count(*) FROM comments WHERE comment_id = $1`, written) == 1
	})
	if n := count(t, s, `SELECT count(*) FROM comments WHERE author_id = $1`, rep); n != len(mine) {
		t.Errorf("the next day, %d of %d comments under the replacement", n, len(mine))
	}
	if n := count(t, s, `SELECT count(*) FROM comment_authors WHERE author_id = $1 OR author_id LIKE 'pfbid%' OR author_id LIKE 'fb:account:erased:%'`, person); n != 0 {
		t.Errorf("%d author rows for the erased person", n)
	}
	// Neither what the crawler sent nor the unified contract shows them.
	seen := map[int64]bool{}
	for _, r := range contractRecords(t, s, topics.Comment, contract.TopicComment) {
		if r.Timestamp.Before(from) {
			continue
		}
		for _, x := range []string{"pfbid0", "Zz ", "zz.", "zz_", "yntheticPerson"} {
			if strings.Contains(string(r.Value), x) {
				t.Errorf("%s: a comment sent the next day names the person (%q)", strings.TrimPrefix(r.Topic, s.Cfg.Kafka.TopicPrefix), x)
			}
		}
		if c := (&fbv1.Comment{}); strings.HasSuffix(r.Topic, topics.Comment) && proto.Unmarshal(r.Value, c) == nil && mine[c.CommentId] {
			seen[c.CommentId] = true
			if a := c.Author; a.GetId() != rep || a.GetName()+a.GetUrl()+a.GetAvatarUrl() != "" {
				t.Errorf("the crawler sent comment %d by %v", c.CommentId, a)
			}
		}
	}
	if len(seen) != len(mine) {
		t.Errorf("the crawler sent %d of %d comments", len(seen), len(mine))
	}
}
