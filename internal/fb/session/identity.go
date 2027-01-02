// Package session manages logged-out identities: a proxy exit, a browser
// fingerprint, cookies and the tokens bootstrapped from page HTML.
package session

import (
	"context"
	"crypto/rand"
	"fmt"
	"hash/fnv"
	"math/big"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/htmlx"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/transport"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// Identity is used by one task at a time (see Pool.Acquire).
type Identity struct {
	ID       string
	Endpoint proxy.Endpoint
	FP       Fingerprint
	Doer     transport.Doer
	Base     *url.URL

	mu           sync.Mutex
	tokens       htmlx.Tokens
	bootstrapped time.Time
	health       float64
	consecBlocks int
	// maxBlocks is how many rate limits in a row close it: MaxRateLimits, or
	// fewer while its past isn't known (see Pool.rebuild).
	maxBlocks int
	// consecFails counts transport failures in a row: an exit that
	// stopped answering.
	consecFails int
	// consecSoft counts soft errors in a row (transport failures, which
	// say nothing about the tokens, neither count nor reset it).
	consecSoft  int
	requests    int
	maxRequests int
	born        time.Time
	cooldown    time.Time
	retired     string

	req       atomic.Uint64
	gaveAt    atomic.Int64 // when it last read a post's comments (unix)
	limiter   *rate.Limiter
	sessionID string // __s
	dpr       float64

	// observe reports outcomes to the exit's breaker or, for page loads, its
	// page-load gate (set by the pool).
	observe func(c detect.Class, pageLoad bool)
	// kind is what the task that has it reads, and tries whether its next
	// request is the exit's one try after a rest. The pool sets them as it lends
	// it; in between only that task uses them.
	kind  string
	tries bool
	// reserved is the page load the pool reserved on the exit's gate when it
	// created the identity; the first page load uses it.
	reserved bool
}

// reservationTTL is how long the page load reserved for a new identity
// stays good: the slot was its exit's at creation, and another identity
// may take the exit's next slot once the interval passes.
const reservationTTL = 30 * time.Second

// TakeReservation reports whether id still holds the page load reserved
// when it was created (and is young enough to use it), and uses it up.
// Any other page load takes a slot from its exit's gate.
func (id *Identity) TakeReservation() bool {
	id.mu.Lock()
	defer id.mu.Unlock()
	r := id.reserved && time.Since(id.born) < reservationTTL
	id.reserved = false
	return r
}

// holdsReservation reports whether id still holds its creation's page
// load, without using it.
func (id *Identity) holdsReservation() bool {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.reserved && time.Since(id.born) < reservationTTL
}

// GaveComments notes that Facebook just gave id a post's comments.
func (id *Identity) GaveComments() { id.gaveAt.Store(time.Now().Unix()) }

// GivesComments reports whether it did within d. Only then does its answer
// that a post isn't there say something about the post: a session Facebook
// limits, or a query it changed, may get that answer for every post.
func (id *Identity) GivesComments(d time.Duration) bool {
	return time.Since(time.Unix(id.gaveAt.Load(), 0)) < d
}

// markRetired marks id for retirement when it is released.
func (id *Identity) markRetired(reason string) {
	id.mu.Lock()
	if id.retired == "" {
		id.retired = reason
	}
	id.mu.Unlock()
}

func newIdentity(id string, ep proxy.Endpoint, fp Fingerprint, d transport.Doer, base *url.URL, rps float64, burst, maxReq int) *Identity {
	return &Identity{
		ID: id, Endpoint: ep, FP: fp, Doer: d, Base: base,
		health: 1, maxBlocks: MaxRateLimits, maxRequests: maxReq, born: time.Now(),
		limiter:   rate.NewLimiter(rate.Limit(rps), burst),
		sessionID: randAlnum(6) + ":" + randAlnum(6) + ":" + randAlnum(6),
		dpr:       pickDPR(id, fp.DevicePixelRatios),
	}
}

// DPR is the identity's screen pixel ratio: one of its fingerprint's,
// chosen from its id, so an identity restored after a restart keeps its
// screen. 0 when the fingerprint lists none.
func (id *Identity) DPR() float64 { return id.dpr }

func pickDPR(id string, ratios []float64) float64 {
	if len(ratios) == 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))                   // never fails
	return ratios[h.Sum32()%uint32(len(ratios))] //nolint:gosec // len is small
}

// Tokens returns the current token bundle.
func (id *Identity) Tokens() htmlx.Tokens {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.tokens
}

// SetTokens installs freshly extracted tokens.
func (id *Identity) SetTokens(t htmlx.Tokens) {
	id.mu.Lock()
	id.tokens = t
	id.bootstrapped = time.Now()
	id.mu.Unlock()
}

// Bootstrapped reports whether tokens are present.
func (id *Identity) Bootstrapped() bool {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.tokens.Valid()
}

// NextReq returns the next __req value (base36 counter).
func (id *Identity) NextReq() string { return strconv.FormatUint(id.req.Add(1), 36) }

// SessionParam is the per-identity __s value.
func (id *Identity) SessionParam() string { return id.sessionID }

// Wait paces this identity (1 request every few seconds plus jitter).
func (id *Identity) Wait(ctx context.Context) error {
	if err := id.limiter.Wait(ctx); err != nil {
		return err
	}
	// ±40% think-time jitter on top of the token bucket.
	j := jitter(time.Duration(float64(time.Second) / float64(id.limiter.Limit()) * 0.4))
	if j <= 0 {
		return nil
	}
	t := time.NewTimer(j)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// MaxTransportFailures is how many transport failures in a row (timeouts,
// refused or reset connections) retire an identity: its exit has stopped
// answering, and a fresh identity gets another.
const MaxTransportFailures = 3

// rests is how long an identity rests after each rate limit in a row. A limit
// mostly stays with the session, while its exit goes on answering 95% of what
// it is sent; but a rest ends it in one of four or five cases (18% after a
// minute, 26% after a quarter of an hour, 29 December), and a fresh identity
// costs a page load, the scarcest thing fbs has. On 29 December limits closed
// 78 identities an hour while page loads brought 40 to 70. The two long rests
// at the end cost two requests in an hour and a half, one after the other.
var rests = [...]time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour}

// MaxRateLimits is how many rate limits in a row retire an identity as
// "blocked": one more than it has rests, about two hours after the first.
// (11 Nov: two in a row retired 153 an hour.)
const MaxRateLimits = len(rests) + 1

// maxUnknownBlocks closes a session sooner that an older version saved,
// without its rate limits in a row: counted anew, one that Facebook limits
// would be refused another eight times, as after every restart until
// 30 December. Once it is answered, it is like any other.
const maxUnknownBlocks = 2

// Soft errors in a row (server errors, HTML instead of GraphQL, an error
// payload without data): the second drops the identity's tokens, so its next
// use loads a page for fresh ones (stale tokens fail every request alike),
// and MaxSoftErrors retire it, fresh tokens or not: only a request that
// works ends the run. A soft error scores as a success otherwise, so health
// alone would let one identity fail hundreds of requests, and the pool hands
// the identity released last out first.
const (
	softRefreshAfter = 2
	MaxSoftErrors    = 4
)

// Record updates health with one request outcome and returns whether the
// identity must be retired.
func (id *Identity) Record(c detect.Class) (retire bool, reason string) {
	return id.record(c, false)
}

func (id *Identity) record(c detect.Class, pageLoad bool) (retire bool, reason string) {
	id.mu.Lock()
	defer id.mu.Unlock()
	id.requests++
	if n := id.consecBlocks; n > 0 && !pageLoad && (c == detect.OK || c == detect.RateLimited) {
		metrics.IdentityAfterRest.WithLabelValues(strconv.Itoa(n), c.String()).Inc()
	}
	score := 1.0
	switch {
	case c.Blocking():
		score = 0
		id.consecBlocks++
	case c == detect.Transport:
		score = 0.5
	default:
		id.consecBlocks, id.maxBlocks = 0, MaxRateLimits
	}
	id.health = 0.9*id.health + 0.1*score
	if c == detect.Transport {
		id.consecFails++
	} else {
		id.consecFails = 0 // the exit answered
	}
	switch {
	case c == detect.SoftError:
		id.consecSoft++
		if id.consecSoft == softRefreshAfter { // once per run of soft errors
			id.tokens = htmlx.Tokens{}
		}
	case c == detect.Transport, pageLoad && c == detect.OK:
		// Neither says the requests work: a transport failure got no
		// answer, and a page load only brings tokens yet untested.
	default:
		id.consecSoft = 0
	}
	switch {
	case c == detect.Checkpoint:
		id.retired = "checkpoint"
	case c == detect.LoginWall:
		id.retired = "login_wall"
	case id.consecBlocks >= id.maxBlocks:
		id.retired = "blocked"
	case id.consecFails >= MaxTransportFailures:
		// Health alone never retires a dead exit: transport failures
		// score 0.5, which health approaches but never falls below.
		id.retired = "transport"
	case id.consecSoft >= MaxSoftErrors:
		id.retired = "soft_errors"
	case c == detect.RateLimited:
		id.cooldown = time.Now().Add(rests[id.consecBlocks-1])
	case id.health < 0.5 && c != detect.OK:
		// Not on an answer: after a run of limits it is the first one that
		// finds the health this low, and the identity works again.
		id.retired = "unhealthy"
	case id.maxRequests > 0 && id.requests >= id.maxRequests:
		id.retired = "max_requests"
	case !id.Endpoint.ExpiresAt.IsZero() && time.Until(id.Endpoint.ExpiresAt) < time.Minute:
		id.retired = "sticky_expiry"
	}
	return id.retired != "", id.retired
}

// RetireReason is non-empty once the identity must not be reused.
func (id *Identity) RetireReason() string {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.retired
}

// served is how many requests id has made.
func (id *Identity) served() int {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.requests
}

func (id *Identity) coolingDown() bool {
	id.mu.Lock()
	defer id.mu.Unlock()
	return time.Now().Before(id.cooldown)
}

// AfterRest reports whether id's next answer is its first after a rest, or its
// exit's (ExitRest): it says whether the limit is over, not how Facebook takes
// the pace.
func (id *Identity) AfterRest() bool {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.consecBlocks > 0 || id.tries
}

// works reports whether id can send a request now: it has tokens and isn't
// resting after a rate limit.
func (id *Identity) works() bool {
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.retired == "" && id.tokens.Valid() && !time.Now().Before(id.cooldown)
}

// canMove reports whether another crawler can go on with id: it works, and
// its last request did too. A saved session says how many rate limits it had
// in a row, but not its other failures, which would be counted anew there.
func (id *Identity) canMove() bool {
	if _, ok := id.saved(); !ok || !id.works() {
		return false
	}
	id.mu.Lock()
	defer id.mu.Unlock()
	return id.consecBlocks == 0 && id.consecFails == 0 && id.consecSoft == 0
}

// saved returns id's session to keep across a restart: false when it is
// retired, has no tokens, or is on a gateway (whose sticky session expires).
func (id *Identity) saved() (Saved, bool) {
	id.mu.Lock()
	defer id.mu.Unlock()
	if id.retired != "" || !id.tokens.Valid() || (id.Endpoint.Exit == "" && id.Endpoint.URL != "") {
		return Saved{}, false
	}
	return Saved{
		ID: id.ID, Tier: id.Endpoint.Tier, Exit: id.Endpoint.Exit, ExitTag: id.Endpoint.Tag, Profile: id.FP.Profile,
		SessionID: id.sessionID, Req: id.req.Load(), Requests: id.requests, MaxRequests: id.maxRequests,
		Tokens: id.tokens, Bootstrapped: id.bootstrapped, Cookies: id.Doer.Cookies(id.Base), SavedAt: time.Now(),
		Limits: id.consecBlocks, MaxLimits: id.maxBlocks, RestUntil: id.cooldown,
	}, true
}

func randAlnum(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		v, _ := rand.Int(rand.Reader, big.NewInt(int64(len(alphabet))))
		b[i] = alphabet[v.Int64()]
	}
	return string(b)
}

func jitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	v, _ := rand.Int(rand.Reader, big.NewInt(int64(max)))
	return time.Duration(v.Int64())
}

func randRange(lo, hi int) int {
	if hi <= lo {
		return lo
	}
	v, _ := rand.Int(rand.Reader, big.NewInt(int64(hi-lo)))
	return lo + int(v.Int64())
}

func newID() string { return fmt.Sprintf("id-%s", randAlnum(10)) }
