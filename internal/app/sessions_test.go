package app

import (
	"testing"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
)

// A crawler can use one session for each task it runs at once; the retry
// relay, and searches without a source, use none.
func TestSessionUses(t *testing.T) {
	cfg := &config.Config{}
	cfg.Crawler.Slots, cfg.Mentions.Concurrency, cfg.Discovery.Concurrency = 240, 4, 2
	for _, c := range []struct {
		stages []string
		search bool
		want   int
	}{
		{[]string{"retry"}, true, 0},
		{[]string{"search"}, false, 0},
		{[]string{"search"}, true, 2},
		{[]string{"check"}, false, 4},
		{[]string{"page"}, false, 240},
		{[]string{"page", " post", "thread", "retry", "check"}, false, 724},
	} {
		if got := sessionUses(cfg, c.stages, c.search); got != c.want {
			t.Errorf("%v (search %v): %d, want %d", c.stages, c.search, got, c.want)
		}
	}
	cfg.Crawler.Slots, cfg.Crawler.Lanes = 0, map[string]int{"p0": 3, "p1": 4}
	if got := sessionUses(cfg, []string{"post"}, false); got != 7 {
		t.Errorf("fixed slots: %d", got)
	}
}
