package classifier

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

var (
	classifierBreaker = resilience.BreakerSettings{FailureThreshold: 10, OpenDuration: 30 * time.Second, HalfOpenProbes: 1}
	classifierBackoff = resilience.BackoffSettings{BaseDelay: 500 * time.Millisecond, MaximumDelay: 10 * time.Second}
)

type resilienceClock interface {
	Now() time.Time
	After(duration time.Duration) <-chan time.Time
}

type healthChecker interface {
	CheckHealth(ctx context.Context) error
}

type ResilienceSettings struct {
	Timeout           time.Duration
	Concurrency       int
	Attempts          int
	MaximumRetryAfter time.Duration
	QueueTimeout      time.Duration
	Jitter            func(time.Duration) time.Duration
}

type ResilientClassifier struct {
	inner    enrichment.Classifier
	breaker  *resilience.Breaker
	retry    resilience.RetryPolicy
	bulkhead *resilience.Bulkhead
	timeout  time.Duration
}

func NewResilientClassifier(inner enrichment.Classifier, settings ResilienceSettings, clock resilienceClock) *ResilientClassifier {
	backoff := classifierBackoff
	backoff.Jitter = settings.Jitter
	retry := resilience.RetrySettings{Attempts: settings.Attempts, Backoff: backoff, MaximumDecisionDelay: settings.MaximumRetryAfter}
	return &ResilientClassifier{
		inner: inner, breaker: resilience.NewBreaker(classifierBreaker, clock), retry: resilience.NewRetryPolicy(retry, clock),
		bulkhead: resilience.NewBulkhead(settings.Concurrency, settings.QueueTimeout, clock), timeout: settings.Timeout,
	}
}

func (c *ResilientClassifier) Classify(ctx context.Context, request enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
	var response enrichment.ClassificationResponse
	attempts := 0
	err := c.bulkhead.Run(ctx, func(ctx context.Context) error {
		return c.breaker.Run(ctx, func(ctx context.Context) error {
			var err error
			attempts, err = c.retry.Run(ctx, func(ctx context.Context) error {
				callContext, cancel := context.WithTimeout(ctx, c.timeout)
				defer cancel()
				answer, err := c.inner.Classify(callContext, request)
				response = answer
				return err
			}, newRetryDecider())
			return err
		})
	})
	if errors.Is(err, resilience.ErrBulkheadFull) || errors.Is(err, resilience.ErrBreakerOpen) || c.isOutage(ctx, err) {
		return enrichment.ClassificationResponse{}, fmt.Errorf("%w: %w", enrichment.ErrClassifierUnavailable, err)
	}
	if err != nil {
		return enrichment.ClassificationResponse{}, &enrichment.ClassificationFailure{Attempts: attempts, Cause: err}
	}
	response.Attempts = attempts
	return response, nil
}

func (c *ResilientClassifier) BreakerState() string {
	return c.breaker.State()
}

func (c *ResilientClassifier) isOutage(ctx context.Context, err error) bool {
	var failed *CallError
	if !errors.As(err, &failed) || !failed.IsTransient() {
		return false
	}
	health, canCheck := c.inner.(healthChecker)
	if !canCheck {
		return true
	}
	probeContext, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return health.CheckHealth(probeContext) != nil
}

func newRetryDecider() func(error) resilience.RetryDecision {
	invalidAnswers := 0
	return func(err error) resilience.RetryDecision {
		var failed *CallError
		if errors.As(err, &failed) {
			return resilience.RetryDecision{IsRetryable: failed.IsTransient(), Delay: failed.RetryAfter}
		}
		if errors.Is(err, ErrInvalidClassification) {
			invalidAnswers++
			return resilience.RetryDecision{IsRetryable: invalidAnswers == 1}
		}
		return resilience.RetryDecision{}
	}
}
