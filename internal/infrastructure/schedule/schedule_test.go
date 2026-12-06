package schedule

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

type fakeTicker struct {
	ticks   chan time.Time
	stopped chan struct{}
}

func (f *fakeTicker) NewTicker(time.Duration) (<-chan time.Time, func()) {
	return f.ticks, func() { close(f.stopped) }
}

type fakeClock struct {
	mutex   sync.Mutex
	now     time.Time
	step    time.Duration
	delays  []time.Duration
	pending chan time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(c.step)
	return c.now
}

func (c *fakeClock) After(delay time.Duration) <-chan time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.delays = append(c.delays, delay)
	if c.pending != nil {
		return c.pending
	}
	fired := make(chan time.Time, 1)
	fired <- c.now
	return fired
}

func (c *fakeClock) listDelays() []time.Duration {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return slices.Clone(c.delays)
}

type safeBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *safeBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(data)
}

func (b *safeBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

var backoff = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}

func TestTickerJob_Run_ContinuesAfterError(t *testing.T) {
	ticker := &fakeTicker{ticks: make(chan time.Time), stopped: make(chan struct{})}
	logs := &safeBuffer{}
	calls := make(chan int, 2)
	count := 0
	job := NewTickerJob(TickerSettings{
		Name: "purge-idempotency", Interval: time.Hour, Clock: ticker, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		Work: func(context.Context) (int, error) {
			count++
			calls <- count
			if count == 1 {
				return 0, errors.New("database closed")
			}
			return 0, nil
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- job.Run(ctx) }()
	ticker.ticks <- time.Time{}
	<-calls
	ticker.ticks <- time.Time{}
	if second := <-calls; second != 2 {
		t.Fatalf("second tick = %d", second)
	}
	cancel()
	if err := <-done; err != nil || job.Name() != "purge-idempotency" {
		t.Fatalf("Run = %v", err)
	}
	<-ticker.stopped
	if output := logs.String(); strings.Count(output, `"job":"purge-idempotency"`) != 1 || !strings.Contains(output, "database closed") {
		t.Fatalf("logs = %s", output)
	}
}

func TestTickerJob_Run_SilentWhenCanceled(t *testing.T) {
	ticker := &fakeTicker{ticks: make(chan time.Time), stopped: make(chan struct{})}
	logs := &safeBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	job := NewTickerJob(TickerSettings{
		Name: "spikes", Clock: ticker, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		Work: func(ctx context.Context) (int, error) {
			cancel()
			return 0, ctx.Err()
		},
	})
	done := make(chan error, 1)
	go func() { done <- job.Run(ctx) }()
	ticker.ticks <- time.Time{}
	if err := <-done; err != nil || logs.String() != "" {
		t.Fatalf("Run = %v, logs %q", err, logs.String())
	}
}

func TestRestartingJob_Run_RestartsWithBackoff(t *testing.T) {
	clock := &fakeClock{step: time.Second}
	logs := &safeBuffer{}
	calls := 0
	job := NewRestartingJob(RestartSettings{
		Name: "source:hackernews", Backoff: backoff, Clock: clock, Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		Work: func(ctx context.Context) error {
			calls++
			if calls <= 2 {
				return errors.New("stream reset")
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- job.Run(ctx) }()
	for len(clock.listDelays()) < 2 {
		waitBriefly()
	}
	cancel()
	if err := <-done; err != nil || job.Name() != "source:hackernews" {
		t.Fatalf("Run = %v", err)
	}
	if delays := clock.listDelays(); !slices.Equal(delays, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("delays = %v", delays)
	}
	if strings.Count(logs.String(), "stream reset") != 2 {
		t.Fatalf("logs = %s", logs.String())
	}
}

func TestRestartingJob_Run_ResetsFailuresAfterLongSuccess(t *testing.T) {
	clock := &fakeClock{step: 11 * time.Minute}
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	job := NewRestartingJob(RestartSettings{
		Name: "source:github", Backoff: backoff, Clock: clock, Logger: slog.New(slog.DiscardHandler),
		Work: func(context.Context) error {
			calls++
			if calls == 3 {
				cancel()
			}
			return nil
		},
	})
	if err := job.Run(ctx); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if delays := clock.listDelays(); !slices.Equal(delays, []time.Duration{time.Second, time.Second}) {
		t.Fatalf("delays = %v", delays)
	}
}

func TestRestartingJob_Run_CanceledDuringBackoff(t *testing.T) {
	clock := &fakeClock{pending: make(chan time.Time)}
	ctx, cancel := context.WithCancel(context.Background())
	job := NewRestartingJob(RestartSettings{
		Name: "source:jetstream", Backoff: backoff, Clock: clock, Logger: slog.New(slog.DiscardHandler),
		Work: func(context.Context) error { return errors.New("dial failed") },
	})
	done := make(chan error, 1)
	go func() { done <- job.Run(ctx) }()
	for len(clock.listDelays()) < 1 {
		waitBriefly()
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func waitBriefly() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	<-ctx.Done()
}

type namedWork struct {
	name string
	runs *int
}

func (w namedWork) Name() string { return w.name }

func (w namedWork) Run(context.Context) error {
	*w.runs++
	return nil
}

func TestNewRestartingJobs_PrefixesEveryName(t *testing.T) {
	runs := 0
	jobs := NewRestartingJobs([]namedWork{{name: "bluesky", runs: &runs}, {name: "feed", runs: &runs}}, RestartGroupSettings{Prefix: "source:", Backoff: backoff})
	if len(jobs) != 2 || jobs[0].Name() != "source:bluesky" || jobs[1].Name() != "source:feed" {
		t.Fatalf("jobs = %+v", jobs)
	}
}
