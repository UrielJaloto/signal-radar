package discovery

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

func (s *Service) ProbeCandidates(ctx context.Context) (int, error) {
	isLeader, err := s.dependencies.Lease.TryAcquire(ctx)
	if err != nil {
		return 0, fmt.Errorf("acquiring the probe lease: %w", err)
	}
	if !isLeader {
		return 0, nil
	}
	probed := s.probeTargets(ctx, s.dependencies.Catalog.ListTargets(), s.dependencies.Clock.Now())
	if len(probed) == 0 {
		return 0, nil
	}
	if err := s.dependencies.Publisher.PublishTargets(ctx, probed); err != nil {
		return 0, fmt.Errorf("publishing probe results: %w", err)
	}
	return len(probed), nil
}

func listProbeable(known []target.Target, now time.Time, limit int) []target.Target {
	probeable := []target.Target{}
	for _, candidate := range known {
		if candidate.CanProbe(now) {
			probeable = append(probeable, candidate)
		}
	}
	slices.SortFunc(probeable, func(left, right target.Target) int {
		return cmp.Or(left.ChangedAt().Compare(right.ChangedAt()), cmp.Compare(left.Key(), right.Key()))
	})
	return probeable[:min(len(probeable), max(limit, 0))]
}

func applyOutcome(candidate *target.Target, outcome ProbeOutcome, now time.Time) error {
	if outcome == ProbeValid {
		return candidate.Activate(now)
	}
	if candidate.State() == target.StatePaused {
		return candidate.Pause(now)
	}
	return candidate.Reject(now)
}

func countActive(known []target.Target) int {
	count := 0
	for _, candidate := range known {
		count += boolToCount(candidate.State() == target.StateActive)
	}
	return count
}

func (s *Service) probeTargets(ctx context.Context, known []target.Target, now time.Time) []target.Target {
	activeCount := countActive(known)
	probed := []target.Target{}
	for _, candidate := range listProbeable(known, now, s.settings.ProbeRate) {
		outcome, err := s.dependencies.Prober.Probe(ctx, candidate)
		if err != nil {
			continue
		}
		if outcome == ProbeValid && activeCount >= s.settings.MaximumActive {
			continue
		}
		if applyOutcome(&candidate, outcome, now) == nil {
			activeCount += boolToCount(candidate.State() == target.StateActive)
			probed = append(probed, candidate)
		}
	}
	return probed
}

func boolToCount(condition bool) int {
	if condition {
		return 1
	}
	return 0
}

func sortTargets(targets []target.Target) {
	slices.SortFunc(targets, func(left, right target.Target) int { return cmp.Compare(left.Key(), right.Key()) })
}
