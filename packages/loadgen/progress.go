package main

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

const unreachableReadings = 3

var (
	ErrStageStalled     = errors.New("pipeline stopped making progress")
	ErrStageUnreachable = errors.New("stage metrics unreachable")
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
