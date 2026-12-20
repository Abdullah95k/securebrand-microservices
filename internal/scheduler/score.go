package scheduler

import "math"

// Score tiers (the contract's AccountRequest tiers: hot, warm, long tail,
// dormant). They order the crawl and choose what the budget's stretch
// lengthens; they never drop a page (no caps in production, D-008).
const (
	ScoreHot      = "hot"
	ScoreWarm     = "warm"
	ScoreLongTail = "long_tail"
	ScoreDormant  = "dormant"
)

// ScoreTiers are the tiers in order, best first.
var ScoreTiers = []string{ScoreHot, ScoreWarm, ScoreLongTail, ScoreDormant}

// Score is a page's account score, 0 to 1, and its tier: the mean of
//
//   - reach: followers on a log scale (10 million is 1);
//   - relevance: its Iraq relevance score over 10; a page on the main list
//     counts as fully relevant (the client chose it), and one never read
//     as half;
//   - activity: posts a day on a log scale (10 a day is 1).
//
// A dormant page (DormantTier) is in the dormant tier whatever it scores.
func Score(followers int64, relevance *float64, listed bool, postsPerDay float64, dormant bool) (float64, string) {
	reach := math.Min(1, math.Log10(1+math.Max(0, float64(followers)))/7)
	rel := 0.5
	switch {
	case listed:
		rel = 1
	case relevance != nil:
		rel = math.Min(1, math.Max(0, *relevance)/10)
	}
	activity := math.Min(1, math.Log1p(math.Max(0, postsPerDay))/math.Log(11))
	s := (reach + rel + activity) / 3
	switch {
	case dormant:
		return s, ScoreDormant
	case s >= 0.6:
		return s, ScoreHot
	case s >= 0.35:
		return s, ScoreWarm
	}
	return s, ScoreLongTail
}
