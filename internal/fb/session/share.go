package session

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// Sessions are shared between the crawlers (PoolConfig.Share). A crawler
// starts with what stopped ones left, and each new session costs a page
// load, the scarcest thing fbs has. So a crawler that got few would stay
// without for hours while another holds three times its part (28 December:
// posts 146, replies 4). Every look, each crawler tells the others what it
// has and what its tasks could use, and all work out the same parts from
// that, by weight (PoolConfig.Weight): sessions on the same exit share its
// pace, so what one crawler gets, another doesn't. One with less than its part
// takes what lies ready; one with more passes sessions on as its tasks finish
// with them.

const (
	// shareTTL is how long what a crawler told counts: one that stopped
	// without a word is soon left out.
	shareTTL = 20 * time.Second
	// needLooks is over how many looks a crawler's need is its highest: a
	// line that is empty for a moment must not send its sessions away.
	needLooks = 12
)

// Need is what one crawler has and could use of a tier's sessions.
type Need struct {
	// Have counts the sessions that can work now, not those resting after a
	// rate limit.
	Have int `json:"have"`
	// Need is one for each task that reads or waits for a session.
	Need int `json:"need"`
	// Weight is the crawler's PoolConfig.Weight; 0, from an older version, is 1.
	Weight int `json:"weight,omitempty"`
}

// parts shares total sessions between crawlers by weight: each next one goes
// to the crawler with the fewest for its weight, so that each has at least
// one, and none gets more than it needs. Every crawler gets the same answer
// from the same figures.
func parts(all map[string]Need, total int) map[string]int {
	out := make(map[string]int, len(all))
	// before reports whether a gets the next session rather than b.
	before := func(a, b string) bool {
		wa, wb := max(1, all[a].Weight), max(1, all[b].Weight)
		if x, y := out[a]*wb, out[b]*wa; x != y {
			return x < y
		}
		if wa != wb {
			return wa > wb
		}
		return a < b
	}
	for ; total > 0; total-- {
		next, found := "", false
		for o, n := range all {
			if out[o] < n.Need && (!found || before(o, next)) {
				next, found = o, true
			}
		}
		if !found {
			break
		}
		out[next]++
	}
	return out
}

// passOn is how many sessions owner should pass on, given everyone's part
// and what lies ready for the others already. A crawler less than a tenth
// short is left as it is: figures a few seconds old always differ a little.
func passOn(owner string, all map[string]Need, part map[string]int, ready int) int {
	short, over := 0, 0
	for o, n := range all {
		if d := part[o] - n.Have; d > 0 && d*10 > part[o] {
			short += d
		} else if d < 0 {
			over -= d
		}
	}
	mine := all[owner].Have - part[owner]
	if short -= ready; short <= 0 || mine <= 0 {
		return 0
	}
	return min(mine, (short*mine+over-1)/over) // its part of what they lack
}

// share is one look: see RunResume.
func (p *Pool) share(ctx context.Context) error {
	if err := p.sendLeaving(ctx); err != nil {
		return err
	}
	mine, waiting := p.needs()
	told, ready, err := p.cfg.Store.Tell(ctx, p.owner, mine, shareTTL)
	if err != nil {
		p.setPassOn(nil)
		return err
	}
	var left []Snapshot
	for tier := range mine {
		if waiting[tier] > 0 {
			left, err = p.cfg.Store.TakeOrphans(ctx, p.owner)
			break
		}
	}
	orphans := map[string]int{}
	for _, snap := range left {
		for _, s := range snap.Sessions {
			if !s.resting() {
				orphans[s.Tier]++
			}
		}
	}
	want, lack := map[string]*int{}, map[string]int{}
	all, part := map[string]map[string]Need{}, map[string]map[string]int{}
	for tier, m := range mine {
		all[tier] = map[string]Need{}
		total := ready[tier] + orphans[tier]
		for o, byTier := range told {
			all[tier][o] = byTier[tier]
			total += byTier[tier].Have
		}
		part[tier] = parts(all[tier], total)
		n := max(0, min(waiting[tier], part[tier][p.owner]-m.Have))
		want[tier], lack[tier] = &n, n
		for what, v := range map[string]int{"have": m.Have, "need": m.Need, "part": part[tier][p.owner]} {
			metrics.SessionShare.WithLabelValues(tier, what).Set(float64(v))
		}
	}
	quota := func(tier string) *int { return want[tier] }
	if len(left) > 0 {
		_, rerr := p.resume(ctx, left, quota)
		err = errors.Join(err, rerr)
	}
	pass, took := map[string]int{}, false
	for tier, m := range mine {
		if n := *want[tier]; n > 0 && ready[tier] > 0 {
			ss, terr := p.cfg.Store.Take(ctx, tier, n)
			added, back := p.resumeSessions(ss, quota)
			metrics.SessionsMoved.WithLabelValues(tier, "taken").Add(float64(added))
			if len(back) > 0 {
				terr = errors.Join(terr, p.cfg.Store.Give(context.WithoutCancel(ctx), tier, back))
			}
			err = errors.Join(err, terr)
		}
		if m.Have > part[tier][p.owner] {
			pass[tier] = passOn(p.owner, all[tier], part[tier], ready[tier]+orphans[tier])
		}
		if n := lack[tier] - *want[tier]; n > 0 {
			m.Have += n
			mine[tier], took = m, true
		}
	}
	p.setPassOn(pass)
	if took { // the others reckon with it at once
		_, _, terr := p.cfg.Store.Tell(ctx, p.owner, mine, shareTTL)
		err = errors.Join(err, terr)
	}
	return err
}

// needs is what this crawler has and could use, by tier, and how many tasks
// wait for a session now.
func (p *Pool) needs() (needs map[string]Need, waiting map[string]int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	needs, waiting = map[string]Need{}, map[string]int{}
	tiers := map[string]int{} // those with sessions, or tasks waiting for one
	for tier := range p.live {
		tiers[tier] = 0
	}
	for tier, l := range p.line {
		tiers[tier] = len(l.first) + len(l.rest)
	}
	have := map[string]int{}
	for id := range p.all {
		if id.works() {
			have[id.Endpoint.Tier]++
		}
	}
	for tier, w := range tiers {
		now := p.live[tier] - len(p.idle[tier]) + w
		seen := append(p.needed[tier], now)
		seen = seen[max(0, len(seen)-needLooks):]
		p.needed[tier] = seen
		waiting[tier] = min(w, p.room(tier))
		needs[tier] = Need{Have: have[tier], Need: min(slices.Max(seen), have[tier]+p.room(tier)), Weight: p.cfg.Weight}
	}
	return needs, waiting
}

// setPassOn sets how many sessions of each tier leave for other crawlers:
// idle ones now, the rest as tasks release them (Release).
func (p *Pool) setPassOn(n map[string]int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.passOn = map[string]int{}
	for tier, more := range n {
		p.idle[tier] = slices.DeleteFunc(p.idle[tier], func(id *Identity) bool {
			if more == 0 || !id.canMove() {
				return false
			}
			more--
			p.leaving = append(p.leaving, id)
			return true
		})
		p.passOn[tier] = more
	}
}

// sendLeaving gives the sessions set aside for other crawlers away. This
// crawler's checkpoint is renewed without them first: one that died later
// would else leave them a second time. Those that couldn't be given stay.
func (p *Pool) sendLeaving(ctx context.Context) error {
	p.mu.Lock()
	ids := p.leaving
	p.leaving = nil
	for _, id := range ids {
		p.drop(id)
	}
	p.mu.Unlock()
	if len(ids) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel() // done also when the crawler stops: half done, a session could be in two places
	_, err := p.Checkpoint(ctx)
	byTier, given := map[string][]Saved{}, map[string]bool{}
	for _, id := range ids {
		if s, ok := id.saved(); ok {
			byTier[s.Tier] = append(byTier[s.Tier], s)
		}
	}
	for tier, s := range byTier {
		if err != nil {
			break
		}
		if err = p.cfg.Store.Give(ctx, tier, s); err == nil {
			given[tier] = true
			metrics.SessionsMoved.WithLabelValues(tier, "given").Add(float64(len(s)))
		}
	}
	for _, id := range ids {
		if given[id.Endpoint.Tier] {
			id.Doer.Close()
			continue
		}
		p.mu.Lock()
		p.add(id)
		p.mu.Unlock()
	}
	return err
}

// add makes id one of the pool's idle identities, drop takes it off its
// books; p.mu is held.
func (p *Pool) add(id *Identity) {
	tier := id.Endpoint.Tier
	p.live[tier]++
	p.idle[tier] = append(p.idle[tier], id)
	p.all[id] = struct{}{}
	metrics.IdentityActive.WithLabelValues(tier).Set(float64(p.live[tier]))
	p.cond.Broadcast()
}

func (p *Pool) drop(id *Identity) {
	tier := id.Endpoint.Tier
	p.live[tier]--
	delete(p.all, id)
	metrics.IdentityActive.WithLabelValues(tier).Set(float64(p.live[tier]))
}
