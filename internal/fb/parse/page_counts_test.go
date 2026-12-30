package parse

import (
	"fmt"
	"strings"
	"testing"
)

// The header's lines come as texts with the ranges of their formatting, on
// either side of the text itself. A count is the line's number, never a
// range's length ("length":4 of the bold "1.4M").
func TestPageCounts(t *testing.T) {
	const ranges = `"delight_ranges":[],"inline_style_ranges":[{"inline_style":"BOLD","length":%d,"offset":0}],"ranges":[]`
	count := func(n int64) *int64 { return &n }
	same := func(got, want *int64) bool { return (got == nil) == (want == nil) && (got == nil || *got == *want) }
	show := func(n *int64) string {
		if n == nil {
			return "none"
		}
		return fmt.Sprint(*n)
	}
	for _, c := range []struct {
		lines            []string
		followers, likes *int64
	}{
		{[]string{"1.4M followers"}, count(1_400_000), nil},
		{[]string{"549K followers"}, count(549_000), nil},
		{[]string{"1,234 followers"}, count(1_234), nil},
		{[]string{"980 followers"}, count(980), nil},
		{[]string{"1 follower"}, count(1), nil},
		{[]string{"980 people follow this"}, count(980), nil},
		{[]string{"1.8M likes"}, nil, count(1_800_000)},
		{[]string{"980 people like this"}, nil, count(980)},
		{[]string{"1.8M likes", "1.4M followers", "0 following"}, count(1_400_000), count(1_800_000)},
		{[]string{"0 following"}, nil, nil},
		{[]string{"Followers"}, nil, nil},
		{[]string{"Likes"}, nil, nil},
		{[]string{"Thank you to our 500 followers for 3 good years"}, nil, nil},
		{[]string{"We like 3 things"}, nil, nil},
		{[]string{"12 people are talking about this"}, nil, nil},
		// The sentence comes first and doesn't take the count's place.
		{[]string{"Our 500 followers like 3 things", "549K followers", "12K likes"}, count(549_000), count(12_000)},
	} {
		for _, shape := range []struct{ name, text string }{
			{"ranges before the text", `{"text":{` + ranges + `,"text":%q}}`},
			{"ranges after the text", `{"text":{"text":%[2]q,` + strings.Replace(ranges, "%d", "%[1]d", 1) + `}}`},
			{"no ranges", `{"text":%[2]q}`},
		} {
			var content []string
			for _, l := range c.lines {
				content = append(content, fmt.Sprintf(shape.text, len(strings.Fields(l)[0]), l))
			}
			html := `<script type="application/json">{"user":{"__typename":"User","id":"100064000000001","name":"Some Name",` +
				`"profile_social_context":{"content":[` + strings.Join(content, ",") + `]}}}</script>`
			p, rep := Page([]byte(html), 100064000000001, 0)
			if p == nil {
				t.Fatalf("%v, %s: no page: %+v", c.lines, shape.name, rep)
			}
			if !same(p.FollowersCount, c.followers) || !same(p.LikesCount, c.likes) {
				t.Errorf("%v, %s: followers %s, likes %s, want %s and %s", c.lines, shape.name,
					show(p.FollowersCount), show(p.LikesCount), show(c.followers), show(c.likes))
			}
		}
	}
}
