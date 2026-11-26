package resilience

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var ErrBulkheadFull = errors.New("bulkhead full")

type Bulkhead struct {
	slots        chan struct{}
	queueTimeout time.Duration
	waiter       afterWaiter
}

func NewBulkhead(capacity int, queueTimeout time.Duration, waiter afterWaiter) *Bulkhead {
	return &Bulkhead{slots: make(chan struct{}, capacity), queueTimeout: queueTimeout, waiter: waiter}
}

func (b *Bulkhead) Run(ctx context.Context, work func(context.Context) error) error {
	if err := b.acquireSlot(ctx); err != nil {
		return err
	}
	defer func() { <-b.slots }()
	return work(ctx)
}

func (b *Bulkhead) CountInUse() int {
	return len(b.slots)
}

func (b *Bulkhead) acquireSlot(ctx context.Context) error {
	select {
	case b.slots <- struct{}{}:
		return nil
	default:
	}
	select {
	case b.slots <- struct{}{}:
		return nil
	case <-b.waiter.After(b.queueTimeout):
		return fmt.Errorf("%w: queue timeout of %s", ErrBulkheadFull, b.queueTimeout)
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ErrBulkheadFull, ctx.Err())
	}
}
