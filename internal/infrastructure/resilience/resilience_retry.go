package resilience

import (
	"context"
	"time"
)

type RetryDecision struct {
	IsRetryable bool
	Delay       time.Duration
}

type RetrySettings struct {
	Attempts             int
	Backoff              BackoffSettings
	MaximumDecisionDelay time.Duration
}

type RetryPolicy struct {
	settings RetrySettings
	waiter   afterWaiter
}

func NewRetryPolicy(settings RetrySettings, waiter afterWaiter) RetryPolicy {
	return RetryPolicy{settings: settings, waiter: waiter}
}

func (p RetryPolicy) Run(ctx context.Context, work func(context.Context) error, decide func(error) RetryDecision) (int, error) {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return attempt - 1, err
		}
		err := work(ctx)
		if err == nil {
			return attempt, nil
		}
		decision := decide(err)
		if !decision.IsRetryable || attempt >= p.settings.Attempts {
			return attempt, err
		}
		if err := p.waitBeforeRetry(ctx, p.calculateDelay(attempt, decision)); err != nil {
			return attempt, err
		}
	}
}

func (p RetryPolicy) calculateDelay(attempt int, decision RetryDecision) time.Duration {
	if decision.Delay > 0 {
		return min(decision.Delay, p.settings.MaximumDecisionDelay)
	}
	return p.settings.Backoff.CalculateDelay(attempt)
}

func (p RetryPolicy) waitBeforeRetry(ctx context.Context, delay time.Duration) error {
	select {
	case <-p.waiter.After(delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
