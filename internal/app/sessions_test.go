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

// The crawlers that read share their sessions, unless it is switched off.
func TestSharesSessions(t *testing.T) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	for stage, want := range map[string]bool{"page": true, " post": true, "thread": true, "retry": false, "search": false, "check": false} {
		if got := sharesSessions(cfg, []string{stage}); got != want {
			t.Errorf("%q: %v, want %v", stage, got, want)
		}
	}
	for _, c := range []struct {
		stages []string
		want   int
	}{{[]string{"page"}, 1}, {[]string{" post"}, 8}, {[]string{"thread"}, 3}, {[]string{"page", "post", "thread", "retry"}, 12}, {[]string{"check"}, 0}} {
		if got := sessionWeight(cfg, c.stages); got != c.want {
			t.Errorf("weight of %v: %d, want %d", c.stages, got, c.want)
		}
	}
	cfg.Crawler.ShareSessions = false
	if sharesSessions(cfg, []string{"post"}) {
		t.Error("switched off, and it shares")
	}
}
