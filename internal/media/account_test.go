package media

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
	"github.com/abdullah95k/securebrand-microservices/internal/topics"
)

// Every ready event names its account: a profile picture's or cover's own,
// a post's or comment's media its page's, an erased page's replacement (in
// place of its stand-in number, which is never sent), and the janitor's
// re-announcements the same as the first.
func TestReadyEventsNameTheAccount(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	brokers, prefix := testenv.Kafka(t), testenv.TopicPrefix()
	prod, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, TopicPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	key := []byte("secret")
	rep := gdpr.NewReplacement()
	syn := gdpr.SyntheticID(rep)
	// Page 9 was erased (D-098): its content is kept under rep.
	if _, err := db.Exec(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, synthetic_id) VALUES ('author', $1, $2, $3)`,
		hex.EncodeToString(gdpr.AccountKey(key, 9)), rep, syn); err != nil {
		t.Fatal(err)
	}
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write([]byte("jpeg bytes"))
	}))
	defer cdn.Close()
	d := &Downloader{DB: db, S3: fakeS3(t), Bucket: "media", Producer: prod, HTTP: cdn.Client(), TTL: time.Hour, MaxBytes: 1 << 20, HMACKey: key}
	type want struct {
		owner   string
		page    int64
		account string
	}
	media := map[string]struct {
		m    *fbv1.Media
		want want
	}{
		"00000000-0000-0000-0000-0000000000f1": {&fbv1.Media{Kind: fbv1.MediaKind_MEDIA_KIND_PHOTO, OwnerType: "comment", OwnerId: 70, PostId: 7,
			CommentId: ptr(int64(70)), PageId: 8, AuthorKey: []byte{1}}, want{"comment", 8, "fb:account:8"}},
		"00000000-0000-0000-0000-0000000000f2": {&fbv1.Media{Kind: fbv1.MediaKind_MEDIA_KIND_PHOTO, OwnerType: "post", OwnerId: 7, PostId: 7,
			PageId: 8}, want{"post", 8, "fb:account:8"}},
		"00000000-0000-0000-0000-0000000000f3": {&fbv1.Media{Kind: fbv1.MediaKind_MEDIA_KIND_COVER, OwnerType: "page", OwnerId: 8,
			PageId: 8}, want{"page", 8, "fb:account:8"}},
		"00000000-0000-0000-0000-0000000000f4": {&fbv1.Media{Kind: fbv1.MediaKind_MEDIA_KIND_PHOTO, OwnerType: "post", OwnerId: 90, PostId: 90,
			PageId: 9}, want{"post", 0, rep}},
	}
	for id, c := range media {
		c.m.MediaId, c.m.FbMediaId, c.m.Variant, c.m.SourceUrl = id, "f"+id[len(id)-1:], "orig", cdn.URL+"/"+id
		v, err := proto.Marshal(task.NewMedia("job", c.m))
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Handle(ctx, &kgo.Record{Value: v}); err != nil {
			t.Fatal(err)
		}
	}
	// The janitor announces each again, as after a retryable failure.
	j := &Janitor{DB: db, Producer: prod, TTL: time.Hour}
	for id := range media {
		ready := &fbv1.MediaReady{MediaId: id, Object: &fbv1.S3Object{}}
		if err := j.fillReady(ctx, ready); err != nil {
			t.Fatal(err)
		}
		b := prod.NewBatch()
		if err := b.AddProto(ctx, topics.MediaReady, id, ready); err != nil {
			t.Fatal(err)
		}
		if err := b.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(prod.Topic(topics.MediaReady)), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	seen := map[string]int{}
	for len(seen) < len(media) || anyBelow(seen, 2) {
		fs := cl.PollFetches(pctx)
		if pctx.Err() != nil {
			t.Fatalf("read %v", seen)
		}
		for _, r := range fs.Records() {
			var ev fbv1.MediaReady
			if err := proto.Unmarshal(r.Value, &ev); err != nil {
				t.Fatal(err)
			}
			seen[ev.MediaId]++
			w := media[ev.MediaId].want
			if ev.OwnerType != w.owner || ev.PageId != w.page || ev.AccountId != w.account {
				t.Errorf("%s (announcement %d): owner %q page %d account %q, want %+v", ev.MediaId, seen[ev.MediaId], ev.OwnerType, ev.PageId, ev.AccountId, w)
			}
		}
	}
}

func anyBelow(m map[string]int, n int) bool {
	for _, v := range m {
		if v < n {
			return true
		}
	}
	return false
}

func ptr[T any](v T) *T { return &v }
