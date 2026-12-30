package session

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/htmlx"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
)

// Store keeps each crawler's sessions and its exits' page-load pacing, so
// the next crawler resumes them instead of loading a page on every exit at
// once, the burst Facebook walls. A running crawler checkpoints them every
// few minutes under a lease it renews; when it stops (or its lease runs out
// because it died without stopping), its last snapshot is free for another
// crawler to take, once.
type Store interface {
	// Checkpoint replaces owner's snapshot and renews its lease for lease.
	Checkpoint(ctx context.Context, owner string, s Snapshot, lease time.Duration) error
	// Release ends owner's lease at once: it stopped, and its snapshot is
	// free to take.
	Release(ctx context.Context, owner string) error
	// TakeOrphans removes and returns the snapshots of crawlers other than
	// self whose lease has ended. Each snapshot goes to one crawler.
	TakeOrphans(ctx context.Context, self string) ([]Snapshot, error)

	// Tell stores for ttl what owner has and needs, by tier, and returns
	// what every crawler told lately, owner's own included, and how many
	// given sessions of owner's tiers lie ready (Give).
	Tell(ctx context.Context, owner string, needs map[string]Need, ttl time.Duration) (all map[string]map[string]Need, ready map[string]int, err error)
	// Give leaves sessions of a tier for the crawlers that are short of
	// them, and Take removes and returns at most n: each goes to one crawler.
	Give(ctx context.Context, tier string, s []Saved) error
	Take(ctx context.Context, tier string, n int) ([]Saved, error)
}

// Snapshot is what one crawler leaves for the next.
type Snapshot struct {
	Owner   string    `json:"owner"`
	SavedAt time.Time `json:"saved_at"`
	// Final marks the snapshot a crawler wrote as it stopped; a periodic one
	// left behind means it stopped without saving (it crashed, or was
	// killed).
	Final    bool                       `json:"final"`
	Sessions []Saved                    `json:"sessions"`
	Exits    map[string]proxy.ExitState `json:"exits"`
}

// Saved is a session kept across a restart. It names its exit, never the
// proxy URL, which holds the proxy's credentials.
type Saved struct {
	ID           string            `json:"id"`
	Tier         string            `json:"tier"`
	Exit         string            `json:"exit"`     // <tier>#<n>; empty for direct egress
	ExitTag      string            `json:"exit_tag"` // the endpoint's one-way digest (proxy.Endpoint.Tag)
	Profile      string            `json:"profile"`
	SessionID    string            `json:"session_id"`
	Req          uint64            `json:"req"`
	Requests     int               `json:"requests"`
	MaxRequests  int               `json:"max_requests"`
	Tokens       htmlx.Tokens      `json:"tokens"`
	Bootstrapped time.Time         `json:"bootstrapped"`
	Cookies      map[string]string `json:"cookies"`
	SavedAt      time.Time         `json:"saved_at"`
	// Limits are its rate limits in a row, MaxLimits how many close it, and
	// RestUntil is when its rest after the last one ends: a restart takes
	// nothing off them. MaxLimits is 0 from a version that didn't save them.
	Limits    int       `json:"limits,omitempty"`
	MaxLimits int       `json:"max_limits,omitempty"`
	RestUntil time.Time `json:"rest_until,omitzero"`
}

// resting reports whether s still rests after a rate limit.
func (s Saved) resting() bool { return time.Now().Before(s.RestUntil) }

// SavedSessionTTL is how long a saved session stays good to resume: past
// it, its tokens have likely expired, and a page load is due anyway.
const SavedSessionTTL = 12 * time.Hour

// RedisStore keeps the snapshots in Redis: one key per crawler, a lease key
// per crawler, and the set of crawlers that have a snapshot. NS (the Kafka
// topic prefix) keeps deployments sharing a Redis apart.
type RedisStore struct {
	R  redis.Cmdable
	NS string
}

// Every key is in one hash slot.
func (s *RedisStore) tag() string                  { return "{" + s.NS + "fbs:sessions}" }
func (s *RedisStore) ownersKey() string            { return s.tag() + ":owners" }
func (s *RedisStore) snapKey(owner string) string  { return s.tag() + ":snap:" + owner }
func (s *RedisStore) leaseKey(owner string) string { return s.tag() + ":lease:" + owner }
func (s *RedisStore) needersKey() string           { return s.tag() + ":needers" }
func (s *RedisStore) needKey(owner string) string  { return s.tag() + ":need:" + owner }
func (s *RedisStore) givenKey(tier string) string  { return s.tag() + ":given:" + tier }

func (s *RedisStore) Checkpoint(ctx context.Context, owner string, snap Snapshot, lease time.Duration) error {
	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	// Kept past every pause it holds, so a later start still waits it out.
	keep := SavedSessionTTL
	for _, st := range snap.Exits {
		keep = max(keep, time.Until(st.PausedUntil)+time.Hour)
	}
	_, err = s.R.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, s.snapKey(owner), b, keep)
		p.Set(ctx, s.leaseKey(owner), 1, lease)
		p.SAdd(ctx, s.ownersKey(), owner)
		p.Expire(ctx, s.ownersKey(), keep)
		return nil
	})
	return err
}

func (s *RedisStore) Release(ctx context.Context, owner string) error {
	return s.R.Del(ctx, s.leaseKey(owner), s.needKey(owner)).Err()
}

func (s *RedisStore) TakeOrphans(ctx context.Context, self string) ([]Snapshot, error) {
	owners, err := s.R.SMembers(ctx, s.ownersKey()).Result()
	if err != nil {
		return nil, err
	}
	var out []Snapshot
	for _, o := range owners {
		if o == self {
			continue
		}
		alive, err := s.R.Exists(ctx, s.leaseKey(o)).Result()
		if err != nil {
			return out, err
		}
		if alive > 0 {
			continue // still running: its sessions are in use
		}
		b, err := s.R.GetDel(ctx, s.snapKey(o)).Bytes()
		_ = s.R.SRem(ctx, s.ownersKey(), o).Err()
		switch {
		case errors.Is(err, redis.Nil):
			continue // taken by another crawler, or expired
		case err != nil:
			return out, err
		}
		var snap Snapshot
		if json.Unmarshal(b, &snap) != nil {
			continue
		}
		if time.Since(snap.SavedAt) > SavedSessionTTL {
			snap.Sessions = nil // its tokens have likely expired; its pauses still count
		}
		out = append(out, snap)
	}
	return out, nil
}

func (s *RedisStore) Tell(ctx context.Context, owner string, needs map[string]Need, ttl time.Duration) (map[string]map[string]Need, map[string]int, error) {
	b, err := json.Marshal(needs)
	if err != nil {
		return nil, nil, err
	}
	var owners *redis.StringSliceCmd
	given := map[string]*redis.IntCmd{}
	if _, err := s.R.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, s.needKey(owner), b, ttl)
		p.SAdd(ctx, s.needersKey(), owner)
		p.Expire(ctx, s.needersKey(), SavedSessionTTL)
		owners = p.SMembers(ctx, s.needersKey())
		for tier := range needs {
			given[tier] = p.LLen(ctx, s.givenKey(tier))
		}
		return nil
	}); err != nil {
		return nil, nil, err
	}
	ready := map[string]int{}
	for tier, n := range given {
		ready[tier] = int(n.Val())
	}
	keys := make([]string, len(owners.Val()))
	for i, o := range owners.Val() {
		keys[i] = s.needKey(o)
	}
	vals, err := s.R.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, nil, err
	}
	all := map[string]map[string]Need{}
	for i, o := range owners.Val() {
		var n map[string]Need
		if v, ok := vals[i].(string); !ok {
			_ = s.R.SRem(ctx, s.needersKey(), o).Err() // it stopped
		} else if json.Unmarshal([]byte(v), &n) == nil {
			all[o] = n
		}
	}
	return all, ready, nil
}

func (s *RedisStore) Give(ctx context.Context, tier string, saved []Saved) error {
	vals := make([]any, len(saved))
	for i, v := range saved {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		vals[i] = b
	}
	_, err := s.R.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.RPush(ctx, s.givenKey(tier), vals...)
		p.Expire(ctx, s.givenKey(tier), SavedSessionTTL)
		return nil
	})
	return err
}

func (s *RedisStore) Take(ctx context.Context, tier string, n int) ([]Saved, error) {
	vals, err := s.R.LPopCount(ctx, s.givenKey(tier), n).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	var out []Saved
	for _, v := range vals {
		var sv Saved
		if json.Unmarshal([]byte(v), &sv) == nil && time.Since(sv.SavedAt) <= SavedSessionTTL {
			out = append(out, sv)
		}
	}
	return out, err
}
