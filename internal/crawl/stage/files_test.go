package stage

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/emit"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// The files of posts past crawler.files_max_post_age aren't queued, and the
// posts that should have a file and came without one are counted.
func TestPostFiles(t *testing.T) {
	d, _ := workerDeps(t)
	d.Cfg = &config.Config{}
	d.Emit = &emit.Emitter{Producer: d.Producer}
	ctx := context.Background()
	task := postTask("job-files", 2)
	task.Limits = &taskv1.Limits{IncludeMedia: true}
	post := func(age time.Duration, typ fbv1.PostType, ms ...*fbv1.Media) parse.PostBundle {
		return parse.PostBundle{Post: &fbv1.Post{PostId: 2, PageId: 9, Type: typ, CreatedAt: timestamppb.New(time.Now().Add(-age))}, Media: ms}
	}
	photo := &fbv1.Media{MediaId: "00000000-0000-0000-0000-000000000001", Variant: "original", Kind: fbv1.MediaKind_MEDIA_KIND_PHOTO, SourceUrl: "https://scontent.example/1.jpg"}
	thumb := &fbv1.Media{MediaId: "00000000-0000-0000-0000-000000000002", Variant: "thumbnail", Kind: fbv1.MediaKind_MEDIA_KIND_THUMBNAIL, SourceUrl: "https://scontent.example/2.jpg"}
	count := func(typ, file string) float64 {
		return testutil.ToFloat64(metrics.PostFiles.WithLabelValues(typ, file))
	}
	with, without := count("photo", "yes"), count("reel", "no")
	for _, c := range []struct {
		name string
		most time.Duration
		pb   parse.PostBundle
		want int64
	}{
		{"no limit", 0, post(400*24*time.Hour, fbv1.PostType_POST_TYPE_PHOTO, photo), 1},
		{"young", 168 * time.Hour, post(24*time.Hour, fbv1.PostType_POST_TYPE_PHOTO, photo), 1},
		{"old", 168 * time.Hour, post(169*time.Hour, fbv1.PostType_POST_TYPE_PHOTO, photo), 0},
		{"a reel's thumbnail only", 168 * time.Hour, post(time.Hour, fbv1.PostType_POST_TYPE_REEL, thumb), 1},
		{"text", 168 * time.Hour, post(time.Hour, fbv1.PostType_POST_TYPE_STATUS), 0},
	} {
		d.Cfg.Crawler.FilesMaxPostAge = c.most
		b := d.Producer.NewBatch()
		n, err := d.postFiles(ctx, b, task, emit.Source{JobID: "job-files"}, c.pb)
		if err == nil {
			err = b.Wait(ctx)
		}
		if err != nil || n != c.want {
			t.Errorf("%s: %d queued, want %d (%v)", c.name, n, c.want, err)
		}
	}
	if got := count("photo", "yes") - with; got != 3 {
		t.Errorf("%v photos with a file counted, want 3", got)
	}
	if got := count("reel", "no") - without; got != 1 {
		t.Errorf("%v reels without a file counted, want 1", got)
	}
}
