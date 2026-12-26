package app

import (
	"slices"
	"testing"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
)

// With crawler.new_posts, the comments and replies of new posts have a lane
// of their own between on-demand work and the rest of the scheduled work,
// as large as p1; page tasks don't.
func TestNewPostsLane(t *testing.T) {
	c := config.Crawler{Slots: 10, LaneMin: 1, Lanes: map[string]int{"p0": 10, "p1": 8, "p2": 4}}
	names := func(stage string) (out []string) {
		s := laneScheduler(c, stage)
		for _, l := range s.Stats() {
			out = append(out, l.Name)
		}
		return out
	}
	for _, stage := range []string{"page", "post", "thread"} {
		if got := names(stage); !slices.Equal(got, []string{"p0", "p1", "p2"}) {
			t.Errorf("off, %s: lanes %v", stage, got)
		}
	}
	c.NewPosts.Enabled = true
	for stage, want := range map[string][]string{"page": {"p0", "p1", "p2"},
		"post": {"p0", "new", "p1", "p2"}, "thread": {"p0", "new", "p1", "p2"}} {
		if got := names(stage); !slices.Equal(got, want) {
			t.Errorf("on, %s: lanes %v, want %v", stage, got, want)
		}
	}
	for lane, want := range map[string]int{"p0": 10, "new": 8, "p1": 8, "p2": 4} {
		if got := laneMax(c, lane); got != want {
			t.Errorf("%s: at most %d slots, want %d", lane, got, want)
		}
	}
}
