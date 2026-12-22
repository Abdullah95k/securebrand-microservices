package stage

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	taskv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fbs/task/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/parse"
)

// A pinned post stands outside the timeline's order, so an old one says
// nothing of how far back the job looked; nor does a post without a time.
func TestLookedLeavesPinnedPostsOut(t *testing.T) {
	d := &Deps{Jobs: jobs.New(redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()}))}
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	post := func(age time.Duration, pinned bool) parse.PostBundle {
		return parse.PostBundle{Post: &fbv1.Post{CreatedAt: timestamppb.New(now.Add(-age)), IsPinned: proto.Bool(pinned)}}
	}
	d.looked(context.Background(), &taskv1.Task{JobId: "j"}, []parse.PostBundle{
		post(5000*time.Hour, true), post(time.Hour, false), {Post: &fbv1.Post{}}, post(2*time.Hour, false)}, true)
	from, to, err := d.Jobs.Window(context.Background(), "j")
	if err != nil || !from.Equal(now.Add(-2*time.Hour)) || !to.Equal(now.Add(-time.Hour)) {
		t.Fatalf("window %s to %s, %v", from, to, err)
	}
}
