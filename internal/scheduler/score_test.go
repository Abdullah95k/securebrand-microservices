package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/testenv"
)

func f64(v float64) *float64 { return &v }

func TestScore(t *testing.T) {
	for _, c := range []struct {
		name      string
		followers int64
		rel       *float64
		listed    bool
		rate      float64
		dormant   bool
		score     float64
		tier      string
	}{
		{"big listed active page", 10_000_000, nil, true, 10, false, 1, ScoreHot},
		{"listed page, quiet", 1000, nil, true, 0, false, (3.0/7 + 1) / 3, ScoreWarm},
		{"discovered Iraqi page", 100_000, f64(6), false, 1, false, (5.0/7 + 0.6 + math.Log(2)/math.Log(11)) / 3, ScoreWarm},
		{"discovered, not Iraqi", 100, f64(0), false, 0.1, false, (math.Log10(101)/7 + math.Log1p(0.1)/math.Log(11)) / 3, ScoreLongTail},
		{"never read", 0, nil, false, 0, false, 0.5 / 3, ScoreLongTail},
		{"dormant", 10_000_000, nil, true, 0, true, 2.0 / 3, ScoreDormant},
	} {
		s, tier := Score(c.followers, c.rel, c.listed, c.rate, c.dormant)
		if math.Abs(s-c.score) > 0.001 || tier != c.tier {
			t.Errorf("%s: %.3f %s, want %.3f %s", c.name, s, tier, c.score, c.tier)
		}
	}
}

// After a job, a page is scored from its followers, the relevance of its
// page and its posting rate; a page on the main list counts as relevant.
func TestAfterJobScores(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Scheduler.DormantAfter = 0 // no posts in this test: no page is dormant
	if _, err := db.Exec(ctx, `
		INSERT INTO pages (page_id, name, followers_count, relevance_score, relevance_rules) VALUES
			(100064000000001, 'Listed Page', 1000000, 0, NULL),
			(100064000000002, 'Iraqi Page', 1000000, 8, '{region-IQ,phone-964}'),
			(100064000000003, 'Other Page', 100, 0, NULL);
		INSERT INTO page_schedule (page_ref, page_id, interval_seconds, next_run_at, source) VALUES
			('id:100064000000001', 100064000000001, 10800, now(), 'api'),
			('id:100064000000002', 100064000000002, 10800, now(), 'mention'),
			('id:100064000000003', 100064000000003, 10800, now(), 'discovery')`); err != nil {
		t.Fatal(err)
	}
	a := &Adaptive{DB: db, Cfg: cfg, Now: func() time.Time { return time.Now().UTC() }}
	want := map[int64]string{100064000000001: ScoreHot, 100064000000002: ScoreWarm, 100064000000003: ScoreLongTail}
	for id, tier := range want {
		if err := a.AfterJob(ctx, id); err != nil {
			t.Fatal(err)
		}
		var got string
		var score float64
		if err := db.QueryRow(ctx, `SELECT score_tier, score FROM page_schedule WHERE page_id = $1`, id).Scan(&got, &score); err != nil ||
			got != tier || score <= 0 || score > 1 {
			t.Errorf("%d: %s %.3f %v, want %s", id, got, score, err, tier)
		}
	}
}

// Due pages are taken best first, but a page late by a whole interval goes
// before any page on time: a low score is never left behind for long.
func TestPlannerTakesBestFirst(t *testing.T) {
	db := testenv.Postgres(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `
		INSERT INTO page_schedule (page_ref, interval_seconds, next_run_at, score, score_tier, enabled) VALUES
			('v:best.page', 10800, now() - interval '1 minute', 0.9, 'hot', true),
			('v:tail.page', 10800, now() - interval '2 minutes', 0.1, 'long_tail', true),
			('v:late.tail', 10800, now() - interval '4 hours', 0.1, 'long_tail', true)`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, `SELECT page_ref FROM page_schedule WHERE enabled AND next_run_at <= now()
		ORDER BY `+plannerOrder+` LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var ref string
		if err := rows.Scan(&ref); err != nil {
			t.Fatal(err)
		}
		got = append(got, ref)
	}
	if len(got) != 2 || got[0] != "v:late.tail" || got[1] != "v:best.page" {
		t.Fatalf("taken %v, want the late page, then the best", got)
	}
}
