// Package mentions finds the accounts (pages and profiles) our posts and
// comments mention, keeps the list of those not on our main list
// (checked_accounts), and records whether each is public: the persister
// records mention events as it stores new posts and comments, the
// scheduler leader aggregates them and queues checks under a daily cap,
// and the crawler's check stage loads each account logged out, through the
// identity pool and the page-load gate.
package mentions

import (
	"strings"

	"github.com/abdullah95k/securebrand-microservices/internal/crawl/task"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
)

// RefID returns the id of an "id:<n>" reference, 0 for a vanity: the
// main list's own rule (task.RefID).
var RefID = task.RefID

// NormalizeRef reads an account given as an id, a vanity name or a
// facebook.com link: "id:<n>" or "v:<name>", or "" when it names none.
func NormalizeRef(in string) string {
	s := strings.TrimSpace(in)
	switch {
	case s == "":
		return ""
	case strings.HasPrefix(s, "id:"):
		return fbref.ID(s[3:])
	case strings.HasPrefix(s, "v:"):
		return fbref.Vanity(s[2:])
	case strings.Contains(s, "/") || strings.Contains(strings.ToLower(s), "facebook.com") || strings.Contains(strings.ToLower(s), "fb.com"):
		return fbref.URL(s)
	}
	return fbref.Vanity(s)
}
