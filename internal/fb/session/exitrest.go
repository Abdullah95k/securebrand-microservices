package session

import (
	"slices"
	"sync"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// ExitRest keeps one kind of task (a page's timeline, a post's comments, a
// thread's replies) away from an exit that refuses its requests. On 2 January
// half of the exits refused 91% of their timelines for hours and 2% of their
// replies: that limit is on the exit and the query, not on the session. Each of
// an exit's sessions found it out for itself, rested, and tried again, and three
// of four refusals were such tries. Now a few refusals in a row close the exit
// for that kind, for all of this pool's sessions, until one try is answered.
type ExitRest struct {
	// After is how many refusals in a row, from any of the exit's sessions,
	// close it (0: never).
	After int
	// Pause is how long then; each try that is refused doubles it, up to
	// MaxPause.
	Pause, MaxPause time.Duration
}

// exitRests are the exits that refuse a kind of task, or have begun to.
type exitRests struct {
	cfg ExitRest
	now func() time.Time

	mu sync.Mutex
	m  map[exitKind]*exitRest
}

type exitKind struct{ exit, kind string }

type exitRest struct {
	refused int           // in a row, until it closes
	pause   time.Duration // the one it is in, or had last; 0: it hasn't closed
	until   time.Time
	trying  bool // its one try is under way
}

func newExitRests(cfg ExitRest) *exitRests {
	return &exitRests{cfg: cfg, now: time.Now, m: map[exitKind]*exitRest{}}
}

// off reports whether k is never closed: a task or an exit without a name (a
// gateway's exits change with each session).
func (r *exitRests) off(k exitKind) bool { return r.cfg.After <= 0 || k.exit == "" || k.kind == "" }

// open reports whether a task may use the exit now: it doesn't rest, or its
// rest is over and nobody tries it yet.
func (r *exitRests) open(exit, kind string) bool {
	k := exitKind{exit, kind}
	if r.off(k) {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	x := r.m[k]
	return x == nil || x.pause == 0 || !x.trying && !r.now().Before(x.until)
}

// anyOpen reports whether a task of one of the kinds may use the exit now.
func (r *exitRests) anyOpen(exit string, kinds []string) bool {
	return slices.ContainsFunc(kinds, func(kind string) bool { return r.open(exit, kind) })
}

// take tells that a task starts on the exit, and reports whether it is the one
// try after a rest.
func (r *exitRests) take(exit, kind string) bool {
	k := exitKind{exit, kind}
	if r.off(k) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	x := r.m[k]
	if x == nil || x.pause == 0 || x.trying {
		return false
	}
	x.trying = true
	return true
}

// back tells that the task with the try has ended. Without an answer (its
// session's page load failed, or nothing was left to ask) another may try.
func (r *exitRests) back(exit, kind string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if x := r.m[exitKind{exit, kind}]; x != nil {
		x.trying = false
	}
}

// observe counts an answer. What was under way as the exit closed says nothing
// new when it is refused; an answer opens it, whoever got it. It reports
// whether c was an answer or a refusal.
func (r *exitRests) observe(exit, kind string, c detect.Class) bool {
	k := exitKind{exit, kind}
	if r.off(k) || c != detect.OK && c != detect.RateLimited {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	x := r.m[k]
	switch now := r.now(); {
	case c == detect.OK:
		if x != nil && x.pause > 0 {
			metrics.ExitRests.WithLabelValues(kind, "over").Inc()
		}
		delete(r.m, k)
	case x == nil && r.cfg.After > 1:
		r.m[k] = &exitRest{refused: 1}
	case x != nil && x.pause > 0 && now.Before(x.until):
	case x != nil && x.pause > 0:
		x.pause = min(2*x.pause, r.cfg.MaxPause)
		x.until, x.trying = now.Add(x.pause), false
		metrics.ExitRests.WithLabelValues(kind, "longer").Inc()
	default:
		if x == nil {
			x = &exitRest{}
			r.m[k] = x
		}
		if x.refused++; x.refused >= r.cfg.After {
			x.pause, x.until = r.cfg.Pause, now.Add(r.cfg.Pause)
			metrics.ExitRests.WithLabelValues(kind, "begun").Inc()
		}
	}
	n := 0
	for other, x := range r.m {
		if other.kind == kind && x.pause > 0 {
			n++
		}
	}
	metrics.ExitsResting.WithLabelValues(kind).Set(float64(n))
	return true
}
