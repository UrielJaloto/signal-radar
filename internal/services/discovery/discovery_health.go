package discovery

import (
	"context"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

func (s *Service) RecordHealth(ctx context.Context, report HealthReport) error {
	key := report.Format + ":" + report.Reference
	s.healthMutex.Lock()
	tracked, isTracked := s.findTracked(key)
	if !isTracked {
		s.healthMutex.Unlock()
		return fmt.Errorf("%w: %s", ErrUnknownTarget, key)
	}
	previousState := tracked.State()
	if err := applyHealth(&tracked, report, s.dependencies.Clock.Now()); err != nil {
		s.healthMutex.Unlock()
		return fmt.Errorf("recording health of %s: %w", key, err)
	}
	defer s.healthMutex.Unlock()
	if tracked.State() != previousState {
		if err := s.dependencies.Publisher.PublishTargets(ctx, []target.Target{tracked}); err != nil {
			return fmt.Errorf("publishing %s state: %w", key, err)
		}
	}
	s.tracked[key] = tracked
	return nil
}

func (s *Service) findTracked(key string) (target.Target, bool) {
	tracked, isTracked := s.tracked[key]
	cataloged, isCataloged := s.dependencies.Catalog.FindTarget(key)
	if isCataloged && (!isTracked || cataloged.ChangedAt().After(tracked.ChangedAt())) {
		return cataloged, true
	}
	return tracked, isTracked
}

func applyHealth(tracked *target.Target, report HealthReport, now time.Time) error {
	if report.IsFailure {
		return tracked.RecordFailure(now)
	}
	return tracked.RecordSuccess(now, report.Items)
}

func (s *Service) CountTargetsByState() map[string]int {
	counts := map[string]int{}
	for _, known := range s.dependencies.Catalog.ListTargets() {
		counts[known.State()]++
	}
	return counts
}
