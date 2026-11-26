package resilience

import (
	"math/rand/v2"
	"sync"
	"time"
)

const (
	jitterFloor = 0.8
	jitterSpan  = 0.4
)

type nowReader interface {
	Now() time.Time
}

type afterWaiter interface {
	After(duration time.Duration) <-chan time.Time
}

type UnavailableError struct {
	Dependency string
	Cause      error
}

func (e *UnavailableError) Error() string {
	return e.Dependency + " unavailable: " + e.Cause.Error()
}

func (e *UnavailableError) Unwrap() error {
	return e.Cause
}

func (e *UnavailableError) Unavailable() bool {
	return true
}

type BackoffSettings struct {
	BaseDelay    time.Duration
	MaximumDelay time.Duration
	Jitter       func(time.Duration) time.Duration
}

func (b BackoffSettings) CalculateDelay(failures int) time.Duration {
	delay := b.BaseDelay
	for doubling := 1; doubling < failures && delay < b.MaximumDelay; doubling++ {
		delay *= 2
	}
	delay = min(delay, b.MaximumDelay)
	if b.Jitter == nil {
		return delay
	}
	return b.Jitter(delay)
}

func NewJitter(random *rand.ChaCha8) func(time.Duration) time.Duration {
	var mutex sync.Mutex
	generator := rand.New(random)
	return func(delay time.Duration) time.Duration {
		mutex.Lock()
		factor := jitterFloor + jitterSpan*generator.Float64()
		mutex.Unlock()
		return time.Duration(float64(delay) * factor)
	}
}
