package stage

import (
	"context"
	"errors"
	"time"

	"github.com/abdullah95k/securebrand-microservices/internal/crawl/checkpoint"
)

// hold is a run's lease on the stream its task reads. The run lets it go
// while it waits for a session (identity): it asks for nothing yet, and would
// only keep others off the stream for as long, on-demand work too.
type hold struct {
	ckpt               *checkpoint.Store
	scope, task, owner string
	ttl                time.Duration
	lease              *checkpoint.Lease
}

type holdKey struct{}

// holdOf returns the lease of the run ctx belongs to, nil when a stage is
// called without a worker.
func holdOf(ctx context.Context) *hold {
	h, _ := ctx.Value(holdKey{}).(*hold)
	return h
}

func (h *hold) take(ctx context.Context) (bool, error) {
	l, ok, err := h.ckpt.Acquire(ctx, h.scope, h.owner, h.ttl)
	if ok {
		h.lease = l
	}
	return ok, err
}

func (h *hold) drop(ctx context.Context) {
	if h != nil && h.lease != nil {
		h.lease.Release(ctx)
		h.lease = nil
	}
}

// errStreamTaken: while a run waited, another began to read its stream, or a
// copy of its task did the work.
var errStreamTaken = errors.New("stage: another run has the stream")

// retake takes the lease again before the run's first request.
func (h *hold) retake(ctx context.Context) error {
	if h == nil {
		return nil
	}
	if ok, err := h.take(ctx); err != nil {
		return err
	} else if !ok {
		return errStreamTaken
	}
	if _, isDone, err := h.ckpt.Done(ctx, h.task); err != nil {
		return err
	} else if isDone {
		return errStreamTaken
	}
	return nil
}
