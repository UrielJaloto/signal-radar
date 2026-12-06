package schedule

import (
	"context"
	"log/slog"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const failureResetAfter = 10 * time.Minute

type tickerFactory interface {
	NewTicker(interval time.Duration) (<-chan time.Time, func())
}

type afterWaiter interface {
	Now() time.Time
	After(duration time.Duration) <-chan time.Time
}

type TickerSettings struct {
	Name     string
	Interval time.Duration
	Work     func(context.Context) (int, error)
	Clock    tickerFactory
	Logger   *slog.Logger
}

type TickerJob struct {
	settings TickerSettings
}

type RestartSettings struct {
	Name    string
	Work    func(context.Context) error
	Backoff resilience.BackoffSettings
	Clock   afterWaiter
	Logger  *slog.Logger
}

type RestartingJob struct {
	settings RestartSettings
}

func NewTickerJob(settings TickerSettings) *TickerJob {
	return &TickerJob{settings: settings}
}

func (j *TickerJob) Name() string {
	return j.settings.Name
}

func (j *TickerJob) Run(ctx context.Context) error {
	ticks, stop := j.settings.Clock.NewTicker(j.settings.Interval)
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticks:
			j.runOnce(ctx)
		}
	}
}

func (j *TickerJob) runOnce(ctx context.Context) {
	if _, err := j.settings.Work(ctx); err != nil && ctx.Err() == nil {
		j.settings.Logger.ErrorContext(ctx, "scheduled job failed", "job", j.settings.Name, "error", err)
	}
}

type RestartGroupSettings struct {
	Prefix  string
	Backoff resilience.BackoffSettings
	Clock   afterWaiter
	Logger  *slog.Logger
}

func NewRestartingJobs[W lifecycle.Component](works []W, settings RestartGroupSettings) []lifecycle.Component {
	jobs := make([]lifecycle.Component, 0, len(works))
	for _, work := range works {
		jobs = append(jobs, NewRestartingJob(RestartSettings{
			Name: settings.Prefix + work.Name(), Work: work.Run, Backoff: settings.Backoff, Clock: settings.Clock, Logger: settings.Logger,
		}))
	}
	return jobs
}

func NewRestartingJob(settings RestartSettings) *RestartingJob {
	return &RestartingJob{settings: settings}
}

func (j *RestartingJob) Name() string {
	return j.settings.Name
}

func (j *RestartingJob) Run(ctx context.Context) error {
	failures := 0
	for {
		started := j.settings.Clock.Now()
		err := j.settings.Work(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if j.settings.Clock.Now().Sub(started) >= failureResetAfter {
			failures = 0
		}
		failures++
		j.settings.Logger.ErrorContext(ctx, "job stopped, restarting", "job", j.settings.Name, "failures", failures, "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-j.settings.Clock.After(j.settings.Backoff.CalculateDelay(failures)):
		}
	}
}
