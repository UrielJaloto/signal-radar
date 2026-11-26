package resilience

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errWork = errors.New("work failed")

type timedWaiter struct {
	deadline time.Time
	channel  chan time.Time
}

type fakeClock struct {
	mutex   sync.Mutex
	now     time.Time
	waiters []timedWaiter
	delays  []time.Duration
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) After(duration time.Duration) <-chan time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.delays = append(c.delays, duration)
	channel := make(chan time.Time, 1)
	c.waiters = append(c.waiters, timedWaiter{deadline: c.now.Add(duration), channel: channel})
	return channel
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(duration)
	pending := c.waiters[:0]
	for _, waiter := range c.waiters {
		if waiter.deadline.After(c.now) {
			pending = append(pending, waiter)
			continue
		}
		waiter.channel <- c.now
	}
	c.waiters = pending
}

func (c *fakeClock) countWaiters() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.waiters)
}

type instantWaiter struct {
	delays []time.Duration
}

func (w *instantWaiter) After(duration time.Duration) <-chan time.Time {
	w.delays = append(w.delays, duration)
	channel := make(chan time.Time, 1)
	channel <- time.Time{}
	return channel
}

type silentWaiter struct{}

func (silentWaiter) After(time.Duration) <-chan time.Time {
	return make(chan time.Time)
}

func failWork(context.Context) error {
	return errWork
}

func succeedWork(context.Context) error {
	return nil
}

func newClassifierBreaker(clock *fakeClock) *Breaker {
	return NewBreaker(BreakerSettings{FailureThreshold: 10, OpenDuration: 30 * time.Second, HalfOpenProbes: 1}, clock)
}

func runTimes(breaker *Breaker, count int, work func(context.Context) error) {
	for range count {
		_ = breaker.Run(context.Background(), work)
	}
}

func TestBreaker_Run_OpensAfterThreshold(t *testing.T) {
	breaker := newClassifierBreaker(newFakeClock())
	runTimes(breaker, 10, failWork)
	isCalled := false
	err := breaker.Run(context.Background(), func(context.Context) error { isCalled = true; return nil })
	if !errors.Is(err, ErrBreakerOpen) || isCalled || breaker.State() != StateOpen {
		t.Fatalf("error = %v, called = %t, state = %s", err, isCalled, breaker.State())
	}
}

func TestBreaker_Run_HalfOpenSuccessCloses(t *testing.T) {
	clock := newFakeClock()
	breaker := newClassifierBreaker(clock)
	runTimes(breaker, 10, failWork)
	clock.Advance(30 * time.Second)
	if err := breaker.Run(context.Background(), succeedWork); err != nil || breaker.State() != StateClosed {
		t.Fatalf("error = %v, state = %s", err, breaker.State())
	}
}

func TestBreaker_Run_HalfOpenFailureReopens(t *testing.T) {
	clock := newFakeClock()
	breaker := newClassifierBreaker(clock)
	runTimes(breaker, 10, failWork)
	clock.Advance(30 * time.Second)
	_ = breaker.Run(context.Background(), failWork)
	clock.Advance(29 * time.Second)
	if err := breaker.Run(context.Background(), succeedWork); !errors.Is(err, ErrBreakerOpen) || breaker.State() != StateOpen {
		t.Fatalf("error = %v, state = %s", err, breaker.State())
	}
	clock.Advance(time.Second)
	if err := breaker.Run(context.Background(), succeedWork); err != nil {
		t.Fatalf("error = %v after the open duration", err)
	}
}

func TestBreaker_Run_HalfOpenLimitsProbes(t *testing.T) {
	clock := newFakeClock()
	breaker := newClassifierBreaker(clock)
	runTimes(breaker, 10, failWork)
	clock.Advance(30 * time.Second)
	release := make(chan struct{})
	done := make(chan error)
	go func() {
		done <- breaker.Run(context.Background(), func(context.Context) error { <-release; return nil })
	}()
	waitForProbe(breaker)
	if err := breaker.Run(context.Background(), succeedWork); !errors.Is(err, ErrBreakerOpen) {
		t.Fatalf("second probe error = %v, want %v", err, ErrBreakerOpen)
	}
	close(release)
	if err := <-done; err != nil || breaker.State() != StateClosed {
		t.Fatalf("probe error = %v, state = %s", err, breaker.State())
	}
}

func waitForProbe(breaker *Breaker) {
	for {
		breaker.mutex.Lock()
		probes := breaker.probes
		breaker.mutex.Unlock()
		if probes == 1 {
			return
		}
	}
}

func TestBreaker_Run_SuccessResetsCount(t *testing.T) {
	breaker := newClassifierBreaker(newFakeClock())
	runTimes(breaker, 9, failWork)
	runTimes(breaker, 1, succeedWork)
	runTimes(breaker, 9, failWork)
	if breaker.State() != StateClosed {
		t.Fatalf("state = %s, want %s", breaker.State(), StateClosed)
	}
}

func TestBreaker_Run_CancelNotCounted(t *testing.T) {
	breaker := newClassifierBreaker(newFakeClock())
	runTimes(breaker, 10, func(context.Context) error { return context.Canceled })
	if breaker.State() != StateClosed {
		t.Fatalf("state = %s, want %s", breaker.State(), StateClosed)
	}
}

func TestBreaker_Run_Concurrent(t *testing.T) {
	breaker := newClassifierBreaker(newFakeClock())
	var group sync.WaitGroup
	for index := range 50 {
		group.Go(func() {
			if index%2 == 0 {
				_ = breaker.Run(context.Background(), failWork)
				return
			}
			_ = breaker.Run(context.Background(), succeedWork)
		})
	}
	group.Wait()
	if state := breaker.State(); state != StateClosed && state != StateOpen {
		t.Fatalf("state = %s", state)
	}
}

func retryAlways(error) RetryDecision {
	return RetryDecision{IsRetryable: true}
}

func failUntil(success int) func(context.Context) error {
	calls := 0
	return func(context.Context) error {
		calls++
		if calls == success {
			return nil
		}
		return fmt.Errorf("call %d: %w", calls, errWork)
	}
}

func TestRetryPolicy_Run_Cases(t *testing.T) {
	settings := RetrySettings{Attempts: 5, Backoff: BackoffSettings{BaseDelay: time.Second, MaximumDelay: 8 * time.Second}, MaximumDecisionDelay: time.Minute}
	cases := []struct {
		name     string
		work     func(context.Context) error
		decide   func(error) RetryDecision
		attempts int
		err      error
	}{
		{name: "succeeds at third", work: failUntil(3), decide: retryAlways, attempts: 3},
		{name: "non-retryable", work: failWork, decide: func(error) RetryDecision { return RetryDecision{} }, attempts: 1, err: errWork},
		{name: "exhausted", work: failUntil(0), decide: retryAlways, attempts: 5, err: errWork},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			attempts, err := NewRetryPolicy(settings, &instantWaiter{}).Run(context.Background(), testCase.work, testCase.decide)
			if attempts != testCase.attempts || !errors.Is(err, testCase.err) {
				t.Fatalf("attempts = %d, error = %v", attempts, err)
			}
		})
	}
}

func TestRetryPolicy_Run_CanceledDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	work := func(context.Context) error { cancel(); return errWork }
	attempts, err := NewRetryPolicy(RetrySettings{Attempts: 5}, silentWaiter{}).Run(ctx, work, retryAlways)
	if attempts != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("attempts = %d, error = %v", attempts, err)
	}
}

func TestRetryPolicy_Run_CanceledBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	attempts, err := NewRetryPolicy(RetrySettings{Attempts: 5}, silentWaiter{}).Run(ctx, succeedWork, retryAlways)
	if attempts != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("attempts = %d, error = %v", attempts, err)
	}
}

func TestRetryPolicy_Run_DelaysBounded(t *testing.T) {
	recorded := make([]time.Duration, 0)
	backoff := BackoffSettings{BaseDelay: time.Second, MaximumDelay: 8 * time.Second, Jitter: func(delay time.Duration) time.Duration {
		recorded = append(recorded, delay)
		return delay
	}}
	waiter := &instantWaiter{}
	_, _ = NewRetryPolicy(RetrySettings{Attempts: 6, Backoff: backoff}, waiter).Run(context.Background(), failWork, retryAlways)
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second}
	if !slices.Equal(recorded, want) || !slices.Equal(waiter.delays, want) {
		t.Fatalf("recorded = %v, waited = %v", recorded, waiter.delays)
	}
}

func TestRetryPolicy_Run_HonorsDecisionDelay(t *testing.T) {
	waiter := &instantWaiter{}
	settings := RetrySettings{Attempts: 2, Backoff: BackoffSettings{BaseDelay: time.Second, MaximumDelay: 10 * time.Second}, MaximumDecisionDelay: time.Minute}
	decide := func(error) RetryDecision { return RetryDecision{IsRetryable: true, Delay: 3 * time.Second} }
	_, _ = NewRetryPolicy(settings, waiter).Run(context.Background(), failUntil(2), decide)
	if !slices.Equal(waiter.delays, []time.Duration{3 * time.Second}) {
		t.Fatalf("waited = %v", waiter.delays)
	}
}

func TestRetryPolicy_Run_DecisionDelayCapped(t *testing.T) {
	clock := newFakeClock()
	settings := RetrySettings{Attempts: 2, Backoff: BackoffSettings{BaseDelay: time.Second, MaximumDelay: 10 * time.Second}, MaximumDecisionDelay: time.Minute}
	decide := func(error) RetryDecision { return RetryDecision{IsRetryable: true, Delay: 600 * time.Second} }
	done := make(chan error)
	go func() {
		_, err := NewRetryPolicy(settings, clock).Run(context.Background(), failUntil(2), decide)
		done <- err
	}()
	for clock.countWaiters() == 0 {
		clock.Now()
	}
	clock.Advance(time.Minute)
	if err := <-done; err != nil || !slices.Equal(clock.delays, []time.Duration{time.Minute}) {
		t.Fatalf("error = %v, waited = %v", err, clock.delays)
	}
}

func TestUnavailableError_Cases(t *testing.T) {
	err := fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", &UnavailableError{Dependency: "postgres", Cause: io.EOF}))
	var unavailable interface{ Unavailable() bool }
	if !errors.As(err, &unavailable) || !unavailable.Unavailable() || !errors.Is(err, io.EOF) {
		t.Fatalf("error = %v", err)
	}
	if message := (&UnavailableError{Dependency: "postgres", Cause: io.EOF}).Error(); message != "postgres unavailable: EOF" {
		t.Fatalf("message = %s", message)
	}
}

func TestBackoffSettings_CalculateDelay_Cases(t *testing.T) {
	backoff := BackoffSettings{BaseDelay: time.Second, MaximumDelay: time.Minute, Jitter: func(delay time.Duration) time.Duration { return delay }}
	cases := map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 7: time.Minute, 10: time.Minute}
	for failures, want := range cases {
		if delay := backoff.CalculateDelay(failures); delay != want {
			t.Fatalf("failures %d: delay = %v, want %v", failures, delay, want)
		}
	}
}

func TestTokenBucket_TakeToken_Cases(t *testing.T) {
	clock := newFakeClock()
	bucket := NewTokenBucket(1, 2, clock)
	first, _ := bucket.TakeToken()
	second, _ := bucket.TakeToken()
	third, wait := bucket.TakeToken()
	if !first || !second || third || wait != time.Second {
		t.Fatalf("takes = %t %t %t, wait = %v", first, second, third, wait)
	}
	clock.Advance(time.Second)
	if fourth, _ := bucket.TakeToken(); !fourth {
		t.Fatal("no token after one second")
	}
}

func TestTokenBucket_TakeToken_Concurrent(t *testing.T) {
	bucket := NewTokenBucket(1, 10, newFakeClock())
	var taken atomic.Int32
	var group sync.WaitGroup
	for range 50 {
		group.Go(func() {
			if isTaken, _ := bucket.TakeToken(); isTaken {
				taken.Add(1)
			}
		})
	}
	group.Wait()
	if taken.Load() != 10 {
		t.Fatalf("taken = %d, want 10", taken.Load())
	}
}

func TestNewJitter_Range(t *testing.T) {
	jitter := NewJitter(rand.NewChaCha8([32]byte{1}))
	for range 10_000 {
		if delay := jitter(time.Second); delay < 800*time.Millisecond || delay > 1200*time.Millisecond {
			t.Fatalf("delay = %v", delay)
		}
	}
}

func TestNewJitter_Concurrent(t *testing.T) {
	jitter := NewJitter(rand.NewChaCha8([32]byte{2}))
	var outside atomic.Int32
	var group sync.WaitGroup
	for range 50 {
		group.Go(func() {
			if delay := jitter(time.Second); delay < 800*time.Millisecond || delay > 1200*time.Millisecond {
				outside.Add(1)
			}
		})
	}
	group.Wait()
	if outside.Load() != 0 {
		t.Fatalf("%d values outside the range", outside.Load())
	}
}

func TestBulkhead_Run_LimitsConcurrency(t *testing.T) {
	bulkhead := NewBulkhead(2, time.Minute, silentWaiter{})
	release := make(chan struct{})
	started := make(chan struct{}, 2)
	var group sync.WaitGroup
	for range 2 {
		group.Go(func() {
			_ = bulkhead.Run(context.Background(), func(context.Context) error { started <- struct{}{}; <-release; return nil })
		})
	}
	<-started
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := bulkhead.Run(ctx, succeedWork)
	if bulkhead.CountInUse() != 2 || !errors.Is(err, ErrBulkheadFull) || !errors.Is(err, context.Canceled) {
		t.Fatalf("in use = %d, error = %v", bulkhead.CountInUse(), err)
	}
	close(release)
	group.Wait()
	if err := bulkhead.Run(context.Background(), succeedWork); err != nil || bulkhead.CountInUse() != 0 {
		t.Fatalf("error = %v, in use = %d", err, bulkhead.CountInUse())
	}
}

func TestBulkhead_Run_QueueTimeout(t *testing.T) {
	clock := newFakeClock()
	bulkhead := NewBulkhead(1, time.Minute, clock)
	release := make(chan struct{})
	held := make(chan struct{})
	go func() {
		_ = bulkhead.Run(context.Background(), func(context.Context) error { close(held); <-release; return nil })
	}()
	<-held
	done := make(chan error)
	go func() { done <- bulkhead.Run(context.Background(), succeedWork) }()
	for clock.countWaiters() == 0 {
		clock.Now()
	}
	clock.Advance(time.Minute)
	if err := <-done; !errors.Is(err, ErrBulkheadFull) {
		t.Fatalf("error = %v, want %v", err, ErrBulkheadFull)
	}
	close(release)
}

func TestBulkhead_Run_WaitsForSlot(t *testing.T) {
	clock := newFakeClock()
	bulkhead := NewBulkhead(1, time.Minute, clock)
	release := make(chan struct{})
	held := make(chan struct{})
	go func() {
		_ = bulkhead.Run(context.Background(), func(context.Context) error { close(held); <-release; return nil })
	}()
	<-held
	done := make(chan error)
	go func() { done <- bulkhead.Run(context.Background(), succeedWork) }()
	for clock.countWaiters() == 0 {
		clock.Now()
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("error = %v", err)
	}
}
