package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Component interface {
	Name() string
	Run(ctx context.Context) error
}

type Resource interface {
	Name() string
	Open(ctx context.Context) error
	Close(ctx context.Context) error
}

type ShutdownNotifier interface {
	NotifyShutdown()
}

type Waiter interface {
	After(duration time.Duration) <-chan time.Time
}

type RunDependencies struct {
	Resources         []Resource
	Components        []Component
	ShutdownNotifiers []ShutdownNotifier
	ShutdownTimeout   time.Duration
	Backoff           func(failures int) time.Duration
	Clock             Waiter
}

type Service struct {
	dependencies RunDependencies
}

func NewService(dependencies RunDependencies) *Service {
	return &Service{dependencies: dependencies}
}

func (s *Service) Run(ctx context.Context) error {
	componentContext, cancelComponents := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelComponents()
	stopContext, stop := context.WithCancel(ctx)
	defer stop()
	results := s.startComponents(componentContext, stop)
	opened, err := s.openResources(stopContext)
	var failures []error
	if err != nil {
		failures = append(failures, err)
	} else {
		<-stopContext.Done()
	}
	s.notifyShutdown()
	cancelComponents()
	failures = append(failures, collectResults(results, len(s.dependencies.Components))...)
	failures = append(failures, s.closeResources(ctx, opened)...)
	return errors.Join(failures...)
}

func (s *Service) startComponents(ctx context.Context, stop context.CancelFunc) <-chan error {
	results := make(chan error, len(s.dependencies.Components))
	for _, component := range s.dependencies.Components {
		go func() {
			err := component.Run(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				stop()
				results <- fmt.Errorf("%s: %w", component.Name(), err)
				return
			}
			results <- nil
		}()
	}
	return results
}

func (s *Service) openResources(ctx context.Context) ([]Resource, error) {
	opened := make([]Resource, 0, len(s.dependencies.Resources))
	for _, resource := range s.dependencies.Resources {
		err := s.openResource(ctx, resource)
		if err != nil && ctx.Err() != nil {
			return opened, nil
		}
		if err != nil {
			return opened, err
		}
		opened = append(opened, resource)
	}
	return opened, nil
}

func (s *Service) openResource(ctx context.Context, resource Resource) error {
	for failures := 1; ; failures++ {
		err := resource.Open(ctx)
		if err == nil || ctx.Err() != nil {
			return err
		}
		if !isUnavailable(err) {
			return fmt.Errorf("%s: %w", resource.Name(), err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.dependencies.Clock.After(s.dependencies.Backoff(failures)):
		}
	}
}

func (s *Service) notifyShutdown() {
	for _, notifier := range s.dependencies.ShutdownNotifiers {
		notifier.NotifyShutdown()
	}
}

func (s *Service) closeResources(ctx context.Context, opened []Resource) []error {
	closeContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.dependencies.ShutdownTimeout)
	defer cancel()
	var failures []error
	for index := len(opened) - 1; index >= 0; index-- {
		if err := opened[index].Close(closeContext); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", opened[index].Name(), err))
		}
	}
	return failures
}

func collectResults(results <-chan error, count int) []error {
	var failures []error
	for range count {
		if err := <-results; err != nil {
			failures = append(failures, err)
		}
	}
	return failures
}

func isUnavailable(err error) bool {
	var outage interface{ Unavailable() bool }
	return errors.As(err, &outage) && outage.Unavailable()
}
