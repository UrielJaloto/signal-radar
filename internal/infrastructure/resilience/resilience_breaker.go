package resilience

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	StateClosed   = "closed"
	StateOpen     = "open"
	StateHalfOpen = "half-open"
)

var ErrBreakerOpen = errors.New("circuit breaker open")

type BreakerSettings struct {
	FailureThreshold int
	OpenDuration     time.Duration
	HalfOpenProbes   int
}

type Breaker struct {
	settings BreakerSettings
	clock    nowReader
	mutex    sync.Mutex
	state    string
	failures int
	probes   int
	openedAt time.Time
}

func NewBreaker(settings BreakerSettings, clock nowReader) *Breaker {
	return &Breaker{settings: settings, clock: clock, state: StateClosed}
}

func (b *Breaker) Run(ctx context.Context, work func(context.Context) error) error {
	if err := b.startCall(); err != nil {
		return err
	}
	err := work(ctx)
	b.recordResult(err)
	return err
}

func (b *Breaker) State() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.state
}

func (b *Breaker) startCall() error {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if b.state == StateOpen && b.clock.Now().Sub(b.openedAt) >= b.settings.OpenDuration {
		b.state, b.probes = StateHalfOpen, 0
	}
	if b.state == StateOpen || b.state == StateHalfOpen && b.probes >= b.settings.HalfOpenProbes {
		return ErrBreakerOpen
	}
	if b.state == StateHalfOpen {
		b.probes++
	}
	return nil
}

func (b *Breaker) recordResult(err error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if errors.Is(err, context.Canceled) {
		b.probes = max(b.probes-1, 0)
		return
	}
	if err == nil {
		b.state, b.failures = StateClosed, 0
		return
	}
	b.failures++
	if b.state == StateHalfOpen || b.failures >= b.settings.FailureThreshold {
		b.state, b.openedAt, b.failures = StateOpen, b.clock.Now(), 0
	}
}
