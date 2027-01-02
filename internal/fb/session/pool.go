package session

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// PoolConfig configures identity creation.
type PoolConfig struct {
	BaseURL        string
	Profile        string // default fingerprint profile
	Timeout        time.Duration
	IdentityRPS    float64
	IdentityBurst  int
	MaxRequestsMin int
	MaxRequestsMax int
	// MaxPerTier caps live identities per tier; Acquire waits at the cap.
	MaxPerTier int
	// Store, when set, keeps sessions across a restart (Save, Resume).
	Store Store
	// Uses is how many identities of a tier this process's tasks can use at
	// once: Resume stops there and leaves the rest to the other crawlers.
	// 0 = as many as MaxPerTier.
	Uses int
	// ResumeByNeed makes RunResume take a session only for a task that waits
	// for one, instead of everything a stopped crawler left.
	ResumeByNeed bool
	// Share makes RunResume keep this crawler's part of all sessions, of
	// those stopped crawlers left and of those at work: see share. Weight is
	// how much of them it gets against the others' weights (0 = 1).
	Share  bool
	Weight int
	// PacedWait is how long Acquire waits for an identity of the tier when no
	// exit can start a new one (they pace or back off their page loads)
	// before it gives up (default 30s).
	PacedWait time.Duration
	// SessionWait, when longer, is how long Acquire and AcquireFirst wait
	// instead (crawler.session_wait), also while no identity is at work: a
	// task that gives up goes to the back of its line. AcquireForPageLoad
	// keeps to PacedWait.
	SessionWait time.Duration
	// ExitRest keeps a kind of task (KindPool) away from an exit that refuses
	// it.
	ExitRest ExitRest
	// MayStart, when set, is asked before each page load for a new identity,
	// once an exit can do it: false leaves it, and the task waits as while the
	// exits pace (crawler.new_sessions_per_hour).
	MayStart func() bool
}

// pacedCreateEvery is how often a waiting Acquire tries again to start a
// new identity, between releases.
const pacedCreateEvery = 5 * time.Second

// DoerFactory builds a transport for an identity (swappable in tests).
type DoerFactory func(o transport.Options) (transport.Doer, error)

// Pool owns this pod's identities. Each identity is leased exclusively.
type Pool struct {
	cfg     PoolConfig
	base    *url.URL
	proxies *proxy.Pool
	fps     map[string]Fingerprint
	newDoer DoerFactory

	// owner names this pool's snapshots in the store (Checkpoint). saving is
	// held while one is taken and stored, so that an older one never
	// replaces a newer.
	owner  string
	saving sync.Mutex

	mu   sync.Mutex
	cond *sync.Cond
	idle map[string][]*Identity
	live map[string]int
	line map[string]*line       // by tier
	all  map[*Identity]struct{} // every live identity, idle or in use

	// refusing are the exits that refuse a kind of task now (ExitRest).
	refusing *exitRests

	// For share, by tier: the need at the last looks, and how many sessions
	// still leave for other crawlers. leaving are those set aside for them,
	// neither idle nor in use.
	needed  map[string][]int
	passOn  map[string]int
	leaving []*Identity
}

func NewPool(cfg PoolConfig, proxies *proxy.Pool, fps map[string]Fingerprint, f DoerFactory) (*Pool, error) {
	base, err := url.Parse(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("session: base url: %w", err)
	}
	if _, ok := fps[cfg.Profile]; !ok {
		return nil, fmt.Errorf("session: no fingerprint for profile %q", cfg.Profile)
	}
	if f == nil {
		f = transport.NewTLS
	}
	if cfg.MaxPerTier <= 0 {
		cfg.MaxPerTier = 512
	}
	if cfg.PacedWait <= 0 {
		cfg.PacedWait = 30 * time.Second
	}
	if cfg.SessionWait <= cfg.PacedWait {
		cfg.SessionWait = 0
	}
	p := &Pool{cfg: cfg, base: base, proxies: proxies, fps: fps, newDoer: f, owner: "crawler-" + randAlnum(10),
		idle: map[string][]*Identity{}, live: map[string]int{}, line: map[string]*line{}, all: map[*Identity]struct{}{},
		needed: map[string][]int{}, passOn: map[string]int{}, refusing: newExitRests(cfg.ExitRest)}
	p.cond = sync.NewCond(&p.mu)
	return p, nil
}

// Base returns the Facebook base URL.
func (p *Pool) Base() *url.URL { return p.base }

// Acquire returns an identity on tier for exclusive use. Fresh identities
// are not bootstrapped yet; the caller bootstraps them on first use.
//
// Callers are served in the order they came. When no exit can start a new
// identity (they pace or back off their page loads), Acquire waits up to
// SessionWait (or PacedWait) for one to be released or for an exit to be
// ready: the task holds its slot rather than going round the retry topics,
// which under load turns into a hot loop of millions of retries and puts it
// behind everything queued since.
func (p *Pool) Acquire(ctx context.Context, tier string) (*Identity, error) {
	return p.For("").Acquire(ctx, tier)
}

// AcquireFirst is Acquire for a task that goes before the others waiting
// for an identity of the tier. One identity in restShare still goes to the
// others, so that they never stand still.
func (p *Pool) AcquireFirst(ctx context.Context, tier string) (*Identity, error) {
	return p.For("").AcquireFirst(ctx, tier)
}

// AcquireOnDemand is AcquireFirst for a task a client waits for: it goes
// before the others there too.
func (p *Pool) AcquireOnDemand(ctx context.Context, tier string) (*Identity, error) {
	return p.For("").AcquireOnDemand(ctx, tier)
}

// KindPool is the pool for tasks that read one kind of thing (a page's
// timeline, a post's comments, a thread's replies): they get no identity on an
// exit that refuses it now (PoolConfig.ExitRest).
type KindPool struct {
	p    *Pool
	kind string
}

// For is the pool for tasks of a kind ("": any, on every exit).
func (p *Pool) For(kind string) KindPool {
	if p.cfg.ExitRest.After <= 0 {
		kind = "" // one line for all
	}
	return KindPool{p, kind}
}

// Acquire is Pool.Acquire for a task of the kind.
func (k KindPool) Acquire(ctx context.Context, tier string) (*Identity, error) {
	return k.p.acquire(ctx, tier, &waiter{kind: k.kind}, nil)
}

// AcquireFirst is Pool.AcquireFirst for a task of the kind.
func (k KindPool) AcquireFirst(ctx context.Context, tier string) (*Identity, error) {
	return k.p.acquire(ctx, tier, &waiter{first: true, kind: k.kind}, nil)
}

// AcquireOnDemand is Pool.AcquireOnDemand for a task of the kind.
func (k KindPool) AcquireOnDemand(ctx context.Context, tier string) (*Identity, error) {
	return k.p.acquire(ctx, tier, &waiter{first: true, onDemand: true, kind: k.kind}, nil)
}

// restShare: while both AcquireFirst and Acquire wait for identities of a
// tier, one in this many goes to Acquire.
const restShare = 4

// waiter is a caller of Acquire, AcquireFirst or AcquireOnDemand in its line.
type waiter struct {
	first, onDemand bool
	kind            string // what its task reads
}

// line is who waits for a tier's identities, in the order they are served:
// AcquireFirst and AcquireOnDemand (first), and Acquire (rest). given counts
// the identities handed out while both wait. waiting counts everyone
// waiting, AcquireForPageLoad's callers too.
type line struct {
	first, rest    []*waiter
	given, waiting int
}

func (l *line) of(w *waiter) *[]*waiter {
	if w.first {
		return &l.first
	}
	return &l.rest
}

func (l *line) join(w *waiter) {
	q := l.of(w)
	at := len(*q)
	if w.onDemand {
		if i := slices.IndexFunc(*q, func(o *waiter) bool { return !o.onDemand }); i >= 0 {
			at = i
		}
	}
	*q = slices.Insert(*q, at, w)
}

func (l *line) leave(w *waiter) {
	q := l.of(w)
	*q = slices.DeleteFunc(*q, func(o *waiter) bool { return o == w })
}

// ahead returns the kinds of task before w on its side of the line, and
// whether w is the first of its own kind. An identity goes to the first whose
// kind its exit doesn't refuse: a task that finds all of them refused must not
// hold up those behind it that don't.
func (l *line) ahead(w *waiter) (kinds []string, first bool) {
	for _, o := range *l.of(w) {
		switch {
		case o == w:
			return kinds, true
		case o.kind == w.kind:
			return nil, false
		case !slices.Contains(kinds, o.kind):
			kinds = append(kinds, o.kind)
		}
	}
	return nil, false
}

// across is the other side of the line from w.
func (l *line) across(w *waiter) []*waiter {
	if w.first {
		return l.rest
	}
	return l.first
}

// both reports whether AcquireFirst and Acquire both wait.
func (l *line) both() bool { return len(l.first) > 0 && len(l.rest) > 0 }

// turn reports whether the next idle identity is for a waiter of w's kind.
func (l *line) turn(w *waiter) bool {
	return !l.both() || w.first == (l.given%restShare != restShare-1)
}

// AcquireForPageLoad is Acquire for a task whose first request is a page
// load (a mention check): it takes an idle identity only when that
// identity's exit can load a page now, or the identity still holds the page
// load reserved when it was created; otherwise it starts a new identity on
// an exit that can (Next reserves the load), or waits as Acquire does.
// Taking any idle identity, such a task would mostly find its exit pacing
// its page loads, give up, and on its retry get the same identity back
// (the one released last is handed out first).
func (p *Pool) AcquireForPageLoad(ctx context.Context, tier string) (*Identity, error) {
	return p.acquire(ctx, tier, nil, p.canLoad)
}

// canLoad reports whether id can load a page now.
func (p *Pool) canLoad(id *Identity) bool {
	return id.holdsReservation() || p.proxies.CanLoadPage(id.Endpoint)
}

// acquire is Acquire for w in the tier's line, or for a caller outside it
// (w nil), who takes only the idle identities usable accepts. One without
// tokens starts with a page load: until its exit can do one, it is of no use
// to those in the line either, and each would be sent away with it in turn.
func (p *Pool) acquire(ctx context.Context, tier string, w *waiter, usable func(*Identity) bool) (*Identity, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	l := p.line[tier]
	if l == nil {
		l = &line{}
		p.line[tier] = l
	}
	l.waiting++
	defer func() { l.waiting-- }()
	var waitUntil, createAt time.Time
	pacedErr := proxy.ErrExitsPaced
	most := p.cfg.PacedWait
	kind := ""
	if w != nil {
		kind = w.kind
		usable = func(id *Identity) bool { return id.Bootstrapped() || p.canLoad(id) }
		if p.cfg.SessionWait > 0 {
			most = p.cfg.SessionWait
			waitUntil = time.Now().Add(most) // the time in the line counts
		}
		l.join(w)
		defer func() {
			l.leave(w)
			p.cond.Broadcast() // the turn may be another's now
		}()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// The others behind the first of their kind neither take nor start
		// an identity.
		var before []string
		mine := w == nil
		if w != nil {
			before, mine = l.ahead(w)
		}
		list, wait := p.idle[tier], !mine
		for i := len(list) - 1; i >= 0 && mine; i-- {
			id := list[i]
			if p.proxies.IsOpen(id.Endpoint) {
				// Its exit bucket is cooling down: retire rather than reuse.
				list = append(list[:i], list[i+1:]...)
				p.idle[tier] = list
				p.drop(id)
				metrics.IdentityRetired.WithLabelValues(tier, "breaker").Inc()
				metrics.IdentityRequests.WithLabelValues("breaker").Observe(float64(id.served()))
				go id.Doer.Close()
				continue
			}
			exit := id.Endpoint.Exit
			if id.coolingDown() || !p.refusing.open(exit, kind) || p.refusing.anyOpen(exit, before) || !usable(id) {
				continue
			}
			if w != nil && !l.turn(w) && slices.ContainsFunc(l.across(w), func(o *waiter) bool { return p.refusing.open(exit, o.kind) }) {
				wait = true // for one of those waiting on the other side
				break
			}
			if l.both() {
				l.given++
			}
			p.idle[tier] = append(list[:i], list[i+1:]...)
			p.lend(id, kind)
			return id, nil
		}
		if !wait && p.live[tier] < p.cfg.MaxPerTier && !time.Now().Before(createAt) {
			p.live[tier]++
			p.mu.Unlock()
			id, err := p.create(tier, kind, before)
			p.mu.Lock()
			if err == nil {
				p.lend(id, kind)
				p.all[id] = struct{}{}
				metrics.IdentityActive.WithLabelValues(tier).Set(float64(p.live[tier]))
				return id, nil
			}
			p.live[tier]--
			// Exits that pace or back off their page loads still serve the
			// identities at work; with every breaker open, a released one
			// would be retired, so there is nothing to wait for.
			waitable := errors.Is(err, proxy.ErrExitsPaced) || (errors.Is(err, proxy.ErrTierOpen) && p.proxies.Available(tier))
			if len(before) == 0 && (!waitable || (p.live[tier] == 0 && (w == nil || p.cfg.SessionWait == 0))) {
				return nil, err // nothing to wait for
			}
			now := time.Now()
			if waitUntil.IsZero() {
				waitUntil = now.Add(most)
			}
			createAt, pacedErr = now.Add(pacedCreateEvery), err
			continue // one may have been released meanwhile
		}
		// At the cap, or no exit can start an identity: wait for a release
		// (or a cooldown to end). A release may never suit a page load at
		// the cap: that wait is bounded too.
		if waitUntil.IsZero() && (w == nil && p.live[tier] >= p.cfg.MaxPerTier || !mine) {
			waitUntil = time.Now().Add(most)
		}
		wake := time.Second
		if !mine {
			wake = most // whoever is ahead wakes the line on leaving it
		}
		if !waitUntil.IsZero() {
			left := time.Until(waitUntil)
			if left <= 0 {
				return nil, pacedErr
			}
			wake = min(wake, left)
		}
		stop := context.AfterFunc(ctx, func() { p.mu.Lock(); p.cond.Broadcast(); p.mu.Unlock() })
		timer := time.AfterFunc(wake, func() { p.mu.Lock(); p.cond.Broadcast(); p.mu.Unlock() })
		p.cond.Wait()
		stop()
		timer.Stop()
	}
}

// lend notes what the task that gets id reads with it.
func (p *Pool) lend(id *Identity, kind string) {
	id.kind, id.tries = kind, p.refusing.take(id.Endpoint.Exit, kind)
}

// Release returns id to the pool, or retires it.
func (p *Pool) Release(id *Identity) {
	tier := id.Endpoint.Tier
	p.mu.Lock()
	defer p.mu.Unlock()
	defer p.cond.Broadcast()
	if id.tries {
		p.refusing.back(id.Endpoint.Exit, id.kind)
	}
	id.kind, id.tries = "", false
	if reason := id.RetireReason(); reason != "" {
		p.drop(id)
		metrics.IdentityRetired.WithLabelValues(tier, reason).Inc()
		metrics.IdentityRequests.WithLabelValues(reason).Observe(float64(id.served()))
		slog.Debug("session: identity retired", "identity", id.ID, "tier", tier, "reason", reason)
		go id.Doer.Close()
		return
	}
	if p.passOn[tier] > 0 && id.canMove() {
		p.passOn[tier]--
		p.leaving = append(p.leaving, id)
		return
	}
	p.idle[tier] = append(p.idle[tier], id)
}

// Retire marks id as unusable and releases it.
func (p *Pool) Retire(id *Identity, reason string) {
	id.markRetired(reason)
	p.Release(id)
}

// create starts an identity on an exit that can load a page and doesn't refuse
// kind, but refuses the kinds of those before the caller in the line.
func (p *Pool) create(tier, kind string, before []string) (*Identity, error) {
	ep, err := p.proxies.NextOf(tier, func(exit string) bool {
		return p.refusing.open(exit, kind) && !p.refusing.anyOpen(exit, before)
	}, p.cfg.MayStart)
	if err != nil {
		return nil, err
	}
	fp := p.fps[p.cfg.Profile]
	d, err := p.newDoer(transport.Options{Profile: fp.Profile, ProxyURL: ep.URL, Timeout: p.cfg.Timeout})
	if err != nil {
		return nil, err
	}
	maxReq := randRange(p.cfg.MaxRequestsMin, p.cfg.MaxRequestsMax)
	id := newIdentity(newID(), ep, fp, d, p.base, p.cfg.IdentityRPS, p.cfg.IdentityBurst, maxReq)
	id.reserved = true // proxies.Next reserved its first page load
	id.observe = p.observer(id)
	return id, nil
}

// observer reports id's outcomes to its exit's breaker and rest or, for page
// loads, its page-load gate.
func (p *Pool) observer(id *Identity) func(detect.Class, bool) {
	ep := id.Endpoint
	return func(c detect.Class, pageLoad bool) {
		if pageLoad {
			p.proxies.ObservePageLoad(ep, c)
			return
		}
		p.proxies.Observe(ep, c)
		if p.refusing.observe(ep.Exit, id.kind, c) {
			id.tries = false // it has its answer
		}
	}
}

// Checkpoint leases: a crawler checkpoints its sessions every
// CheckpointEvery and holds its snapshot for checkpointLease, so one that
// dies without saving leaves sessions at most CheckpointEvery old, free
// for the next crawler within checkpointLease.
const (
	CheckpointEvery = 2 * time.Minute
	checkpointLease = 5 * time.Minute
)

// snapshot returns the sessions of every live identity, idle or in use, and
// the exits' page-load pacing. Identities retired, without tokens, or on a
// gateway are left out.
func (p *Pool) snapshot(final bool) Snapshot {
	p.mu.Lock()
	ids := make([]*Identity, 0, len(p.all))
	for id := range p.all {
		ids = append(ids, id)
	}
	p.mu.Unlock()
	snap := Snapshot{Owner: p.owner, SavedAt: time.Now(), Final: final, Exits: p.proxies.PageGateState()}
	for _, id := range ids {
		if s, ok := id.saved(); ok {
			snap.Sessions = append(snap.Sessions, s)
		}
	}
	return snap
}

// Checkpoint stores this crawler's sessions and pacing under its lease
// (RunCheckpoint calls it every CheckpointEvery). It returns how many
// sessions it stored.
func (p *Pool) Checkpoint(ctx context.Context) (int, error) {
	if p.cfg.Store == nil {
		return 0, nil
	}
	p.saving.Lock()
	defer p.saving.Unlock()
	snap := p.snapshot(false)
	return len(snap.Sessions), p.cfg.Store.Checkpoint(ctx, p.owner, snap, checkpointLease)
}

// RunCheckpoint checkpoints every interval until ctx ends. A failed
// checkpoint is retried at the next one.
func (p *Pool) RunCheckpoint(ctx context.Context, interval time.Duration) error {
	if p.cfg.Store == nil {
		return nil
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if _, err := p.Checkpoint(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("session: checkpoint failed", "err", err)
			}
		}
	}
}

// Save stores this crawler's sessions and pacing as it stops and ends its
// lease, so the next crawler takes them at once, and closes the
// identities. Call it once the crawler has stopped using the pool. It
// returns how many sessions it stored.
func (p *Pool) Save(ctx context.Context) (int, error) {
	if p.cfg.Store == nil {
		return 0, nil
	}
	snap := p.snapshot(true)
	p.mu.Lock()
	ids := make([]*Identity, 0, len(p.all))
	for id := range p.all {
		ids = append(ids, id)
	}
	p.idle, p.live, p.all, p.leaving = map[string][]*Identity{}, map[string]int{}, map[*Identity]struct{}{}, nil
	p.mu.Unlock()
	err := p.cfg.Store.Checkpoint(ctx, p.owner, snap, checkpointLease)
	if err == nil {
		err = p.cfg.Store.Release(ctx, p.owner)
	}
	for _, id := range ids {
		id.Doer.Close()
	}
	if err != nil {
		return 0, err
	}
	return len(snap.Sessions), nil
}

// Resume takes what crawlers that stopped left behind (Save, or the last
// Checkpoint of one that died): their exits' page-load pauses, and at most n
// of their sessions, which become idle identities with their tokens and
// cookies, so the tasks they serve need no page load. Sessions there is no
// room for (n, Uses, MaxPerTier) go back to the store, for this crawler
// later or another now, and so do those that still rest after a rate limit,
// until their rest ends. Those it can't rebuild are dropped: an exit no
// longer configured or cooling down, or another fingerprint profile. It
// returns how many sessions resumed.
func (p *Pool) Resume(ctx context.Context, n int) (int, error) {
	if p.cfg.Store == nil || n <= 0 {
		return 0, nil
	}
	snaps, err := p.cfg.Store.TakeOrphans(ctx, p.owner)
	total, rerr := p.resume(ctx, snaps, func(string) *int { return &n })
	return total, errors.Join(err, rerr)
}

// resume is Resume for snapshots taken from the store; quota is how many
// more sessions of a tier to add, counted down as they are.
func (p *Pool) resume(ctx context.Context, snaps []Snapshot, quota func(tier string) *int) (total int, err error) {
	for _, snap := range snaps {
		p.proxies.RestorePageGate(snap.Exits)
		added, left := p.resumeSessions(snap.Sessions, quota)
		metrics.Bootstraps.WithLabelValues("resumed", "ok").Add(float64(added))
		total += added
		if len(left) > 0 {
			err = errors.Join(err, p.putBack(ctx, snap, left))
		}
		if added == 0 && len(left) == len(snap.Sessions) && len(left) > 0 {
			continue // nothing taken: another crawler will
		}
		// Final=false: the crawler stopped without saving (it crashed or was
		// killed), and these are from its last checkpoint.
		slog.Info("session: resumed a stopped crawler's sessions", "sessions", added, "saved", len(snap.Sessions), "left", len(left),
			"exits", len(snap.Exits), "saved_on_stop", snap.Final, "age", time.Since(snap.SavedAt).Round(time.Second).String())
	}
	return total, err
}

// putBack stores the sessions of snap that this crawler didn't take under
// their old owner again, free to take: at once, or, when all of them rest,
// once the first one's rest ends. It is done even when ctx ends: nobody else
// has them.
func (p *Pool) putBack(ctx context.Context, snap Snapshot, left []Saved) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	snap.Sessions = left
	rested := slices.MinFunc(left, func(a, b Saved) int { return a.RestUntil.Compare(b.RestUntil) }).RestUntil
	if err := p.cfg.Store.Checkpoint(ctx, snap.Owner, snap, max(time.Until(rested), time.Minute)); err != nil {
		return fmt.Errorf("session: %d sessions not put back: %w", len(left), err)
	}
	if time.Now().Before(rested) {
		return nil // the lease keeps them
	}
	return p.cfg.Store.Release(ctx, snap.Owner)
}

// HandOver gives identities this process has leased and needs no more to the
// crawlers, which take their sessions from the store like a stopped
// crawler's (Resume), and retires them here with reason. It returns how many
// had a session to give. Without a store they are only retired.
func (p *Pool) HandOver(ctx context.Context, ids []*Identity, reason string) int {
	snap := Snapshot{Owner: p.owner + "-" + randAlnum(6), SavedAt: time.Now(), Final: true}
	for _, id := range ids {
		if s, ok := id.saved(); ok && p.cfg.Store != nil {
			snap.Sessions = append(snap.Sessions, s)
		}
		p.Retire(id, reason)
	}
	if len(snap.Sessions) == 0 {
		return 0
	}
	if err := p.putBack(ctx, snap, snap.Sessions); err != nil {
		slog.Warn("session: sessions not handed over", "err", err)
		return 0
	}
	return len(snap.Sessions)
}

// room is how many more identities of tier Resume may add; p.mu is held. One
// resting after a rate limit serves no task, so it doesn't count toward Uses:
// a crawler with few slots would else soon hold only such ones.
func (p *Pool) room(tier string) int {
	n := p.cfg.MaxPerTier - p.live[tier]
	if p.cfg.Uses > 0 {
		at := p.live[tier]
		for id := range p.all {
			if id.Endpoint.Tier == tier && id.coolingDown() {
				at--
			}
		}
		n = min(n, p.cfg.Uses-at)
	}
	return max(0, n)
}

// resumeSessions adds the saved sessions to the pool, as many as quota (see
// resume) and the room allow, and returns how many, and those left. One that
// rests is left: it serves no task yet, and the crawler that needs one when
// its rest ends may be another.
func (p *Pool) resumeSessions(saved []Saved, quota func(tier string) *int) (added int, left []Saved) {
	for _, s := range saved {
		n := quota(s.Tier)
		p.mu.Lock()
		full := n == nil || *n <= 0 || p.room(s.Tier) == 0 || s.resting()
		p.mu.Unlock()
		if full {
			left = append(left, s)
			continue
		}
		id := p.rebuild(s)
		if id == nil {
			continue
		}
		p.mu.Lock()
		p.add(id)
		p.mu.Unlock()
		added++
		*n--
	}
	if dropped := len(saved) - added - len(left); dropped > 0 {
		metrics.Bootstraps.WithLabelValues("resumed", "dropped").Add(float64(dropped))
	}
	return added, left
}

// wanted is how many sessions RunResume asks for: with ResumeByNeed one for
// each task waiting for an identity, as far as there is room.
func (p *Pool) wanted() int {
	if !p.cfg.ResumeByNeed {
		return p.cfg.MaxPerTier
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for tier, l := range p.line {
		n += min(l.waiting, p.room(tier))
	}
	return n
}

// RunResume resumes, every interval, what crawlers that stopped after this
// one started left behind: a rolling update starts the new pod first, and
// a crawler that died frees its last checkpoint only when its lease ends.
// With Share it also shares the sessions at work.
func (p *Pool) RunResume(ctx context.Context, interval time.Duration) error {
	if p.cfg.Store == nil {
		return nil
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if p.cfg.Share {
				if err := p.share(ctx); err != nil && ctx.Err() == nil {
					slog.Warn("session: sessions not shared with the other crawlers", "err", err)
				}
			} else if n, err := p.Resume(ctx, p.wanted()); err != nil && ctx.Err() == nil {
				slog.Warn("session: saved sessions not resumed", "resumed", n, "err", err)
			}
		}
	}
}

// rebuild makes a saved session an identity again, on its exit, or returns
// nil when it can't.
func (p *Pool) rebuild(s Saved) *Identity {
	fp := p.fps[p.cfg.Profile]
	if s.Profile != fp.Profile || !s.Tokens.Valid() {
		return nil
	}
	ep, ok := p.proxies.Resume(s.Tier, s.Exit, s.ExitTag)
	if !ok {
		return nil
	}
	d, err := p.newDoer(transport.Options{Profile: fp.Profile, ProxyURL: ep.URL, Timeout: p.cfg.Timeout})
	if err != nil {
		return nil
	}
	for name, v := range s.Cookies {
		d.SetCookie(p.base, name, v)
	}
	id := newIdentity(s.ID, ep, fp, d, p.base, p.cfg.IdentityRPS, p.cfg.IdentityBurst, s.MaxRequests)
	id.tokens, id.bootstrapped = s.Tokens, s.Bootstrapped
	id.sessionID, id.requests = s.SessionID, s.Requests
	id.req.Store(s.Req)
	id.consecBlocks, id.cooldown, id.maxBlocks = s.Limits, s.RestUntil, min(s.MaxLimits, MaxRateLimits)
	if s.MaxLimits == 0 {
		id.maxBlocks = maxUnknownBlocks
	}
	id.observe = p.observer(id)
	return id
}

// Outcome records a GraphQL request's outcome on id and its exit's breaker.
func Outcome(id *Identity, c detect.Class) { outcome(id, c, false) }

// PageOutcome records a page load's outcome on id and its exit's page-load
// gate (not its breaker: see proxy.Pool.ObservePageLoad).
func PageOutcome(id *Identity, c detect.Class) { outcome(id, c, true) }

func outcome(id *Identity, c detect.Class, pageLoad bool) {
	if id.observe != nil {
		id.observe(c, pageLoad)
	}
	if retire, reason := id.record(c, pageLoad); retire {
		slog.Debug("session: identity marked for retirement", "identity", id.ID, "reason", reason, "class", c.String())
	}
}
