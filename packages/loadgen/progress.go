package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

const unreachableReadings = 3

var (
	ErrStageStalled     = errors.New("pipeline stopped making progress")
	ErrStageUnreachable = errors.New("stage metrics unreachable")
	ErrPlanFailed       = errors.New("post plan failed")
)

type progressWatch struct {
	bound  time.Duration
	best   float64
	since  time.Time
	misses map[string]int
}

func newProgressWatch(bound time.Duration, now time.Time) *progressWatch {
	return &progressWatch{bound: bound, best: -1, since: now, misses: map[string]int{}}
}

func (w *progressWatch) checkProgress(endpoints map[string]string, counts StageCounts, progress float64, now time.Time) error {
	if lost := w.recordMisses(endpoints, counts); len(lost) > 0 {
		return fmt.Errorf("%w: %v", ErrStageUnreachable, lost)
	}
	if progress > w.best {
		w.best, w.since = progress, now
		return nil
	}
	if now.Sub(w.since) >= w.bound {
		return fmt.Errorf("%w for %s", ErrStageStalled, w.bound)
	}
	return nil
}

func (w *progressWatch) recordMisses(endpoints map[string]string, counts StageCounts) []string {
	var lost []string
	for stage := range endpoints {
		if _, isRead := counts[stage]; isRead {
			w.misses[stage] = 0
			continue
		}
		w.misses[stage]++
		if w.misses[stage] >= unreachableReadings {
			lost = append(lost, stage)
		}
	}
	slices.Sort(lost)
	return lost
}

const progressInterval = 5 * time.Second

func (r *runner) reportProgress(ctx context.Context, before StageCounts, started time.Time) {
	if r.settings.Progress == nil {
		return
	}
	ticker := time.NewTicker(progressInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			fmt.Fprintln(r.settings.Progress, formatProgress(readStageCounts(r.browser, r.settings.StageMetrics).Since(before), r.expectation.Rows(), now.Sub(started)))
		}
	}
}

func formatProgress(counts StageCounts, wantRows int, elapsed time.Duration) string {
	line := fmt.Sprintf("progress %s", elapsed.Round(time.Second))
	for _, stage := range stageOrder {
		if count, isMeasured := counts[stage]; isMeasured {
			line += fmt.Sprintf(" %s=%.0f", stage, count)
		}
	}
	return line + fmt.Sprintf(" rows_wanted=%d", wantRows)
}
