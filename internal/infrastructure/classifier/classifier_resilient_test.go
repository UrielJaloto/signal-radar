package classifier

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

type timedWaiter struct {
	deadline time.Time
	channel  chan time.Time
}

type fakeClock struct {
	mutex   sync.Mutex
	now     time.Time
	waiters []timedWaiter
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 3, 14, 9, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) After(duration time.Duration) <-chan time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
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

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for !condition() {
		if deadline.Err() != nil {
			t.Fatal("condition not reached")
		}
		runtime.Gosched()
	}
}

var testResilience = ResilienceSettings{Timeout: time.Second, Concurrency: 4, Attempts: 3, MaximumRetryAfter: time.Minute, QueueTimeout: time.Second}

func newResilient(t *testing.T, address string, settings ResilienceSettings) (*ResilientClassifier, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	return NewResilientClassifier(newTestClassifier(t, protocolOpenAI, address, ""), settings, clock), clock
}

func classifyInBackground(classifier *ResilientClassifier) chan error {
	done := make(chan error, 1)
	go func() {
		_, err := classifier.Classify(context.Background(), sampleRequest)
		done <- err
	}()
	return done
}

func TestResilientClassifier_RetriesTransient(t *testing.T) {
	server, _ := startServer(t, reply{status: 503}, reply{status: 503}, reply{status: http.StatusOK, body: openAIBody(validOutput)})
	settings := testResilience
	settings.Jitter = func(delay time.Duration) time.Duration { return delay }
	classifier, clock := newResilient(t, server.URL, settings)
	var response enrichment.ClassificationResponse
	done := make(chan error, 1)
	go func() {
		var err error
		response, err = classifier.Classify(context.Background(), sampleRequest)
		done <- err
	}()
	for range 2 {
		waitFor(t, func() bool { return clock.countWaiters() == 1 })
		clock.Advance(10 * time.Second)
	}
	if err := <-done; err != nil || response.Attempts != 3 || response.Classifier != "openai/m1" {
		t.Fatalf("response = %+v, error = %v", response, err)
	}
}

func TestResilientClassifier_RetryAfterCapped(t *testing.T) {
	server, captured := startServer(t, reply{status: 429, retryAfter: "600"}, reply{status: http.StatusOK, body: openAIBody(validOutput)})
	classifier, clock := newResilient(t, server.URL, testResilience)
	done := classifyInBackground(classifier)
	waitFor(t, func() bool { return clock.countWaiters() == 1 })
	clock.Advance(59 * time.Second)
	if captured.count() != 1 {
		t.Fatal("retried before the capped delay")
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil || captured.count() != 2 {
		t.Fatalf("calls = %d, error = %v", captured.count(), err)
	}
}

func TestResilientClassifier_NoRetryOn400(t *testing.T) {
	server, captured := startServer(t, reply{status: 400})
	classifier, _ := newResilient(t, server.URL, testResilience)
	_, err := classifier.Classify(context.Background(), sampleRequest)
	var failure *enrichment.ClassificationFailure
	if !errors.As(err, &failure) || failure.Attempts != 1 || captured.count() != 1 {
		t.Fatalf("error = %v, calls = %d", err, captured.count())
	}
}

func TestResilientClassifier_InvalidRetriedOnce(t *testing.T) {
	server, captured := startServer(t, reply{status: http.StatusOK, body: openAIBody("nope")})
	settings := testResilience
	settings.Attempts = 5
	classifier, clock := newResilient(t, server.URL, settings)
	done := classifyInBackground(classifier)
	waitFor(t, func() bool { return clock.countWaiters() == 1 })
	clock.Advance(time.Minute)
	var failure *enrichment.ClassificationFailure
	if err := <-done; !errors.As(err, &failure) || failure.Attempts != 2 || !errors.Is(err, ErrInvalidClassification) || captured.count() != 2 {
		t.Fatalf("error = %v, calls = %d", err, captured.count())
	}
}

func TestResilientClassifier_UnknownErrorNotRetried(t *testing.T) {
	cause := errors.New("odd")
	inner := classifierFunc(func(context.Context, enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
		return enrichment.ClassificationResponse{}, cause
	})
	classifier := NewResilientClassifier(inner, testResilience, newFakeClock())
	var failure *enrichment.ClassificationFailure
	if _, err := classifier.Classify(context.Background(), sampleRequest); !errors.As(err, &failure) || failure.Attempts != 1 || !errors.Is(err, cause) {
		t.Fatalf("error = %v", err)
	}
}

func TestResilientClassifier_ExhaustedTransientMeansUnavailable(t *testing.T) {
	inner := classifierFunc(func(context.Context, enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
		return enrichment.ClassificationResponse{}, &CallError{Status: http.StatusInternalServerError, Cause: errors.New("down")}
	})
	settings := testResilience
	settings.Attempts = 1
	classifier := NewResilientClassifier(inner, settings, newFakeClock())
	var failure *enrichment.ClassificationFailure
	if _, err := classifier.Classify(context.Background(), sampleRequest); !errors.Is(err, enrichment.ErrClassifierUnavailable) || errors.As(err, &failure) {
		t.Fatalf("error = %v, want the classifier reported unavailable instead of a dead letter", err)
	}
}

type classifierFunc func(context.Context, enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error)

func (f classifierFunc) Classify(ctx context.Context, request enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
	return f(ctx, request)
}

func TestResilientClassifier_BreakerOpen(t *testing.T) {
	server, captured := startServer(t, reply{status: 400})
	classifier, _ := newResilient(t, server.URL, testResilience)
	for range 10 {
		_, _ = classifier.Classify(context.Background(), sampleRequest)
	}
	_, err := classifier.Classify(context.Background(), sampleRequest)
	if !errors.Is(err, enrichment.ErrClassifierUnavailable) || captured.count() != 10 || classifier.BreakerState() != "open" {
		t.Fatalf("error = %v, calls = %d", err, captured.count())
	}
}

func TestResilientClassifier_Timeout(t *testing.T) {
	var calls atomic.Int32
	stop := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			calls.Add(1)
		}
		select {
		case <-request.Context().Done():
		case <-stop:
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(stop) })
	settings := testResilience
	settings.Timeout, settings.Attempts = 100*time.Millisecond, 2
	classifier, clock := newResilient(t, server.URL, settings)
	done := classifyInBackground(classifier)
	waitFor(t, func() bool { return clock.countWaiters() == 1 })
	clock.Advance(time.Minute)
	var failed *CallError
	if err := <-done; !errors.As(err, &failed) || !failed.IsTransient() || calls.Load() != 2 {
		t.Fatalf("error = %v, calls = %d", err, calls.Load())
	}
}

func holdingServer(t *testing.T) (*httptest.Server, *atomic.Int32, *atomic.Int32, chan struct{}) {
	t.Helper()
	var inFlight, peak atomic.Int32
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		current := inFlight.Add(1)
		for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
		}
		<-release
		inFlight.Add(-1)
		writer.Write([]byte(openAIBody(validOutput)))
	}))
	t.Cleanup(server.Close)
	return server, &inFlight, &peak, release
}

func TestResilientClassifier_Bulkhead(t *testing.T) {
	server, inFlight, peak, release := holdingServer(t)
	settings := testResilience
	settings.Concurrency = 2
	classifier, _ := newResilient(t, server.URL, settings)
	results := make([]chan error, 4)
	for index := range results {
		results[index] = classifyInBackground(classifier)
	}
	waitFor(t, func() bool { return inFlight.Load() == 2 })
	close(release)
	for _, result := range results {
		if err := <-result; err != nil {
			t.Fatalf("error = %v", err)
		}
	}
	if peak.Load() != 2 {
		t.Fatalf("peak in flight = %d", peak.Load())
	}
}

func TestResilientClassifier_BulkheadFull(t *testing.T) {
	server, inFlight, _, release := holdingServer(t)
	settings := testResilience
	settings.Concurrency = 1
	classifier, clock := newResilient(t, server.URL, settings)
	held := classifyInBackground(classifier)
	waitFor(t, func() bool { return inFlight.Load() == 1 })
	queued := classifyInBackground(classifier)
	waitFor(t, func() bool { return clock.countWaiters() == 1 })
	clock.Advance(time.Second)
	if err := <-queued; !errors.Is(err, enrichment.ErrClassifierUnavailable) {
		t.Fatalf("queued error = %v", err)
	}
	close(release)
	if err := <-held; err != nil {
		t.Fatalf("held error = %v", err)
	}
}
