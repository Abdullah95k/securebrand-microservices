// Package proxy hands out proxy endpoints by tier. Only Facebook HTML and
// GraphQL traffic goes through these; media and static files use direct
// datacenter egress.
package proxy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// Endpoint is one proxy exit to use for an identity's lifetime.
type Endpoint struct {
	Tier      string
	URL       string // empty for direct
	SessionID string
	Country   string
	ExpiresAt time.Time // zero = no sticky expiry
	// Bucket groups exits that Facebook likely treats alike: the /24 of
	// static IP endpoints (<tier>/net#<k>, the k-th such range in the list),
	// one endpoint named by host and port (its exit), or a gateway and
	// country (<tier>@<country>). Breakers work per bucket.
	Bucket string
	// Exit names one static exit, <tier>#<n> (its place in the tier's
	// list), for its page-load gate; empty for gateways and direct egress,
	// which are not gated. Names, buckets and tags never carry the
	// endpoint's address or credentials: they go to logs, metric labels and
	// Valkey keys.
	Exit string
	// Tag is a one-way digest of the endpoint (its URL with credentials):
	// a session saved on an exit resumes only on the same endpoint, even
	// after the list was reordered.
	Tag string
}

// Redacted returns the URL without credentials, for logs.
func (e Endpoint) Redacted() string {
	if e.URL == "" {
		return "direct"
	}
	u, err := url.Parse(e.URL)
	if err != nil {
		return "invalid"
	}
	u.User = nil
	return u.String()
}

// Tier produces endpoints. Next returns the next endpoint for which allow
// is true, or ErrTierOpen.
type Tier interface {
	Name() string
	Next(allow func(Endpoint) bool) (Endpoint, error)
	// Buckets lists the tier's buckets.
	Buckets() []string
}

// ErrTierOpen means every exit of the tier has an open breaker or rests after
// a walled page load.
var ErrTierOpen = errors.New("proxy: every exit of the tier is cooling down")

// Pool routes query classes to tiers and keeps a circuit breaker per exit
// bucket: one that is blocked too often stops getting new identities.
type Pool struct {
	tiers    map[string]Tier
	routing  map[string][]string
	breakers *breaker.Set
	pages    *pageGate
}

// New builds a pool from config. A "direct" tier always exists.
func New(cfg config.Proxy) (*Pool, error) {
	p := &Pool{tiers: map[string]Tier{"direct": direct{name: "direct"}}, routing: cfg.Routing, breakers: breaker.New(cfg.Breaker),
		pages: newPageGate(cfg.PageLoads)}
	p.breakers.OnChange = func(bucket string, from, to breaker.State) {
		metrics.BreakerState.WithLabelValues("proxy:" + bucket).Set(float64(to))
		slog.Info("proxy: breaker", "bucket", bucket, "from", from.String(), "to", to.String())
	}
	for _, t := range cfg.Tiers {
		switch t.Kind {
		case "static_list":
			if len(t.Endpoints) == 0 {
				return nil, fmt.Errorf("proxy: tier %s has no endpoints", t.Name)
			}
			sl := &staticList{name: t.Name, endpoints: t.Endpoints, country: t.Country}
			nets := map[string]string{} // a /24 -> its bucket name
			for i, e := range t.Endpoints {
				// Never echo the value: it holds the proxy's credentials.
				u, err := url.Parse(e)
				if err != nil || u.Scheme == "" || u.Hostname() == "" {
					return nil, fmt.Errorf("proxy: tier %s endpoint %d is not a URL like http://user:pass@host:port", t.Name, i+1)
				}
				exit := t.Name + "#" + strconv.Itoa(i+1)
				bucket := exit
				if r := staticNet(e); r != "" {
					if nets[r] == "" {
						nets[r] = t.Name + "/net#" + strconv.Itoa(len(nets)+1)
					}
					bucket = nets[r]
				}
				sl.buckets = append(sl.buckets, bucket)
				sl.exits = append(sl.exits, exit)
				sl.tags = append(sl.tags, EndpointTag(e))
				p.pages.gate(exit)
			}
			p.tiers[t.Name] = sl
		case "gateway":
			if u, err := url.Parse(t.Gateway); err != nil || u.Scheme == "" || u.Hostname() == "" {
				return nil, fmt.Errorf("proxy: tier %s needs a gateway URL like http://host:port", t.Name)
			}
			p.tiers[t.Name] = &gateway{cfg: t}
		case "direct", "":
			if t.Kind == "" && (len(t.Endpoints) > 0 || t.Gateway != "") {
				// Without a kind, proxies would be ignored and traffic would
				// leave from the machine's own IP.
				return nil, fmt.Errorf("proxy: tier %s has endpoints or a gateway but no kind (static_list or gateway)", t.Name)
			}
			p.tiers[t.Name] = direct{name: t.Name}
		default:
			return nil, fmt.Errorf("proxy: tier %s: unknown kind %q", t.Name, t.Kind)
		}
	}
	if len(p.routing) == 0 {
		p.routing = map[string][]string{"default": {"direct"}}
	}
	for class, tiers := range p.routing {
		if !RoutingClasses[class] {
			// Not an error, so a deployment with a stale key keeps running.
			slog.Warn("proxy: routing key is not a query class and is ignored", "key", class,
				"classes", "default, timeline, comments, replies, registry_sync, search")
		}
		for _, t := range tiers {
			if _, ok := p.tiers[t]; !ok {
				return nil, fmt.Errorf("proxy: routing %s references unknown tier %s", class, t)
			}
		}
	}
	return p, nil
}

// RoutingClasses are the keys fb.proxy.routing takes: the query classes
// identities are acquired for, and default. A page load runs on the
// identity's own exit, whatever the class: a session can't change IPs.
var RoutingClasses = map[string]bool{"default": true, "timeline": true, "comments": true, "replies": true, "registry_sync": true,
	"search": true}

// TiersFor returns the tier names to try for a query class, cheapest first.
func (p *Pool) TiersFor(class string) []string {
	if t, ok := p.routing[class]; ok && len(t) > 0 {
		return t
	}
	return p.routing["default"]
}

// Next returns a fresh endpoint from tier for a new identity, skipping
// buckets whose breaker is open or whose page-load gate is closed: a new
// identity starts with a page load, which Next reserves. In a half-open
// bucket the endpoint is the probe. When an exit is only waiting out its
// page-load interval the error is ErrExitsPaced (a short wait); when every
// exit is open or backing off after walls, ErrTierOpen.
func (p *Pool) Next(tier string) (Endpoint, error) { return p.NextOf(tier, nil, nil) }

// NextOf is Next among the exits that allow accepts (nil: all of them). may
// (nil: always) is asked once, when one of them can load a page: false gives
// the page load back and is ErrExitsPaced.
func (p *Pool) NextOf(tier string, allow func(exit string) bool, may func() bool) (Endpoint, error) {
	t, ok := p.tiers[tier]
	if !ok {
		return Endpoint{}, fmt.Errorf("proxy: unknown tier %s", tier)
	}
	paced, backoff, asked, left := false, false, false, false
	ep, err := t.Next(func(e Endpoint) bool {
		if left || p.breakers.IsOpen(e.Bucket) || allow != nil && !allow(e.Exit) {
			return false
		}
		ok, why, restore := p.pages.take(e.Exit)
		if !ok {
			// A claimed exit (ClaimPageLoad) is a short wait, as a paced one.
			paced, backoff = paced || why == "paced" || why == "claimed", backoff || why == "backoff"
			return false
		}
		if may != nil && !asked {
			asked, left = true, !may()
		}
		if left || !p.breakers.Allow(e.Bucket) {
			restore()
			return false
		}
		return true
	})
	if errors.Is(err, ErrTierOpen) {
		switch {
		case left:
			deferred(tier, "new_sessions")
			return Endpoint{}, ErrExitsPaced
		case paced:
			// An exit loads a page again within the interval.
			deferred(tier, "paced")
			return Endpoint{}, ErrExitsPaced
		case backoff:
			// Every waiting exit backs off after walls (15m and up): as
			// long a wait as an open breaker.
			deferred(tier, "backoff")
		}
	}
	return ep, err
}

// TakePageLoad reserves a page load on ep's exit for an identity that
// already has tokens (a profile read). It is false while the exit waits
// between page loads or backs off after a walled one; the caller skips the
// page load rather than risk walling an identity that serves GraphQL.
func (p *Pool) TakePageLoad(ep Endpoint) bool {
	ok, _ := p.PageLoad(ep)
	return ok
}

// PageLoad is TakePageLoad that also says why not: "paced" (the interval)
// or "backoff" (after a walled page load). It implements session.PageGate.
func (p *Pool) PageLoad(ep Endpoint) (bool, string) {
	if ep.Exit == "" {
		return true, ""
	}
	ok, why, _ := p.pages.take(ep.Exit)
	if !ok {
		deferred(ep.Tier, why)
	}
	return ok, why
}

// SetPageLoadHolder names this process in page-load claims; see
// ClaimPageLoad. Call it before the pool is used.
func (p *Pool) SetPageLoadHolder(holder string) { p.pages.holder = holder }

// ClaimPageLoad puts this process (its holder, SetPageLoadHolder) first in
// line for the next page load on any exit sharing the gate: until it takes
// one, or ttl passes, every other process is refused page loads there
// ("claimed"), so the next exit to come free goes to this one. It is for
// fbs-registry-sync's few canary page loads, which would otherwise rarely
// find a free exit while the crawlers keep every exit at its pace. Without
// a shared gate (SharePageGate, Valkey reachable) or a holder it does
// nothing: no other process could see the claim.
func (p *Pool) ClaimPageLoad(ttl time.Duration) error {
	s := p.pages.shared
	if s == nil || p.pages.holder == "" || !s.up() {
		return nil
	}
	err := s.claim(p.pages.holder, ttl)
	if err != nil {
		s.failed(err)
	}
	return err
}

// UnclaimPageLoad drops this process's claim, if it still stands.
func (p *Pool) UnclaimPageLoad() {
	s := p.pages.shared
	if s == nil || p.pages.holder == "" || !s.up() {
		return
	}
	if err := s.unclaim(p.pages.holder); err != nil {
		s.failed(err) // the claim's ttl ends it
	}
}

// CanLoadPage reports whether ep's exit may load a page now: its gate
// neither paces nor backs off. It takes nothing (PageLoad does).
func (p *Pool) CanLoadPage(ep Endpoint) bool {
	return ep.Exit == "" || p.pages.ready(ep.Exit)
}

// Available reports whether tier has a bucket that is not cooling down.
func (p *Pool) Available(tier string) bool {
	t, ok := p.tiers[tier]
	if !ok {
		return false
	}
	if len(t.Buckets()) == 0 {
		return true // direct egress has no breaker
	}
	for _, b := range t.Buckets() {
		if !p.breakers.IsOpen(b) {
			return true
		}
	}
	return false
}

// IsOpen reports whether ep's bucket is cooling down.
func (p *Pool) IsOpen(ep Endpoint) bool { return ep.Bucket != "" && p.breakers.IsOpen(ep.Bucket) }

// Observe records a GraphQL response class for ep's bucket. Blocks and
// transport failures count against it.
func (p *Pool) Observe(ep Endpoint, c detect.Class) {
	if ep.Bucket == "" {
		return
	}
	p.breakers.Observe(ep.Bucket, c.Blocking() || c == detect.Transport)
}

// ObservePageLoad records a page load's class for ep's exit. A walled or
// blocked page load pauses the exit's page loads (its gate) but does not
// count against its breaker: Facebook walls page loads from an exit whose
// GraphQL still works, and an open breaker would retire every identity
// there. A transport failure means the exit itself is failing, so it
// counts against both. Only a page that loads resets the pause; other
// outcomes (no tokens, a missing page) leave it as it is.
func (p *Pool) ObservePageLoad(ep Endpoint, c detect.Class) {
	if ep.Exit != "" {
		outcome := "other"
		switch {
		case c == detect.OK:
			outcome = "ok"
		case c.Blocking():
			outcome = "walled"
		case c == detect.Transport:
			outcome = "failed"
		}
		metrics.ExitPageLoads.WithLabelValues(ep.Exit, outcome).Inc()
	}
	switch {
	case c.Blocking() || c == detect.Transport:
		p.pages.observe(ep.Exit, pageFailed)
	case c == detect.OK:
		p.pages.observe(ep.Exit, pageLoaded)
	}
	if c == detect.Transport && ep.Bucket != "" {
		p.breakers.Observe(ep.Bucket, true)
	}
}

// Resume returns the endpoint of exit on tier, to rebuild there a session
// saved before a restart (session.Pool.Resume). It is false when tier no
// longer has that exit, or its bucket is cooling down. Only static exits and
// direct egress resume: a gateway's sticky sessions expire.
func (p *Pool) Resume(tier, exit, tag string) (Endpoint, bool) {
	switch t := p.tiers[tier].(type) {
	case *staticList:
		for i, e := range t.exits {
			if e == exit {
				ep := t.endpoint(i)
				// The same place in the list, but another endpoint (the list
				// was reordered or changed): its session belongs elsewhere.
				return ep, ep.Tag == tag && !p.IsOpen(ep)
			}
		}
	case direct:
		return Endpoint{Tier: t.name}, exit == ""
	}
	return Endpoint{}, false
}

// EndpointTag is a one-way digest of a static endpoint (its URL, with its
// credentials): it tells whether a saved session's exit is still the same
// endpoint, without naming the address.
func EndpointTag(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:6])
}

// staticNet is the /24 of an endpoint given by IPv4 address (/48 for
// IPv6): exits Facebook likely treats alike share a breaker. "" for an
// endpoint named by hostname: providers that sell static IPs behind one
// hostname give each IP its own port, so each such endpoint is its own
// bucket. The range stays in memory: buckets are named <tier>/net#<k>.
func staticNet(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	ip := net.ParseIP(u.Hostname())
	switch {
	case ip == nil:
		return ""
	case ip.To4() != nil:
		v4 := ip.To4()
		return fmt.Sprintf("%d.%d.%d.0/24", v4[0], v4[1], v4[2])
	default:
		return (&net.IPNet{IP: ip.Mask(net.CIDRMask(48, 128)), Mask: net.CIDRMask(48, 128)}).String()
	}
}

// direct is the machine's own egress, under the tier's configured name.
type direct struct{ name string }

func (d direct) Name() string                               { return d.name }
func (direct) Buckets() []string                            { return nil }
func (d direct) Next(func(Endpoint) bool) (Endpoint, error) { return Endpoint{Tier: d.name}, nil }

type staticList struct {
	name      string
	endpoints []string
	buckets   []string // parallel to endpoints
	exits     []string // parallel to endpoints: <tier>#<n>
	tags      []string // parallel to endpoints
	country   string
	next      atomic.Uint64
}

func (s *staticList) Name() string      { return s.name }
func (s *staticList) Buckets() []string { return s.buckets }

// Next tries every endpoint once, starting one past where the previous call
// started (concurrent callers each see every endpoint).
func (s *staticList) Next(allow func(Endpoint) bool) (Endpoint, error) {
	n := uint64(len(s.endpoints))
	start := s.next.Add(1) - 1
	for k := uint64(0); k < n; k++ {
		ep := s.endpoint(int((start + k) % n))
		if allow(ep) {
			return ep, nil
		}
	}
	return Endpoint{}, ErrTierOpen
}

func (s *staticList) endpoint(i int) Endpoint {
	return Endpoint{Tier: s.name, URL: s.endpoints[i], Country: s.country, Bucket: s.buckets[i], Exit: s.exits[i], Tag: s.tags[i]}
}

// gateway is a rotating residential gateway: the exit IP is chosen by the
// session id embedded in the proxy username and stays sticky for StickyTTL.
type gateway struct {
	cfg config.ProxyTier
}

func (g *gateway) Name() string { return g.cfg.Name }

func (g *gateway) bucket() string {
	country := g.cfg.Country
	if country == "" {
		country = "any"
	}
	return g.cfg.Name + "@" + country
}

func (g *gateway) Buckets() []string { return []string{g.bucket()} }

func (g *gateway) Next(allow func(Endpoint) bool) (Endpoint, error) {
	if !allow(Endpoint{Tier: g.cfg.Name, Bucket: g.bucket()}) {
		return Endpoint{}, ErrTierOpen
	}
	sess := randomSession()
	ttl := g.cfg.StickyTTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	user := g.cfg.UsernameTemplate
	if user == "" {
		user = "{user}-session-{session}"
	}
	user = strings.NewReplacer(
		"{user}", g.cfg.Username,
		"{country}", g.cfg.Country,
		"{session}", sess,
		"{ttl_min}", strconv.Itoa(int(ttl.Minutes())),
	).Replace(user)
	u, _ := url.Parse(g.cfg.Gateway)
	u.User = url.UserPassword(user, g.cfg.Password)
	return Endpoint{
		Tier:      g.cfg.Name,
		URL:       u.String(),
		SessionID: sess,
		Country:   g.cfg.Country,
		ExpiresAt: time.Now().Add(ttl),
		Bucket:    g.bucket(),
	}, nil
}

func randomSession() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
