package matching

import (
	"context"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

type MatchedPublisher interface {
	PublishMatched(ctx context.Context, matched []MatchedSignal) error
}

type TrendCounter interface {
	IncrementBuckets(ctx context.Context, increments []trend.Increment) error
}

type WatchStore interface {
	ApplyWatches(upserts []watch.Watch, removals []WatchKey) []watch.Watch
	ReplaceMatcher(matcher match.Matcher)
	Matcher() match.Matcher
}

type Clock interface {
	Now() time.Time
}

type Service struct {
	publisher MatchedPublisher
	trends    TrendCounter
	watches   WatchStore
	clock     Clock
}

func NewService(publisher MatchedPublisher, trends TrendCounter, watches WatchStore, clock Clock) *Service {
	return &Service{publisher: publisher, trends: trends, watches: watches, clock: clock}
}

func (s *Service) ApplyWatchChanges(changes []WatchChange) int {
	upserts := make([]watch.Watch, 0, len(changes))
	removals := make([]WatchKey, 0)
	skipped := 0
	for _, change := range keepLatestWatchChanges(changes) {
		key := WatchKey{TenantID: change.TenantID, WatchID: change.WatchID}
		if change.IsDeleted || !change.IsEnabled {
			removals = append(removals, key)
			continue
		}
		built, err := s.buildWatch(change)
		if err != nil {
			skipped++
			continue
		}
		upserts = append(upserts, built)
	}
	current := s.watches.ApplyWatches(upserts, removals)
	s.watches.ReplaceMatcher(match.NewMatcher(current))
	return skipped
}

func keepLatestWatchChanges(changes []WatchChange) []WatchChange {
	positions := make(map[WatchKey]int, len(changes))
	latest := make([]WatchChange, 0, len(changes))
	for _, change := range changes {
		key := WatchKey{TenantID: change.TenantID, WatchID: change.WatchID}
		if position, isSeen := positions[key]; isSeen {
			latest[position] = change
			continue
		}
		positions[key] = len(latest)
		latest = append(latest, change)
	}
	return latest
}

func (s *Service) buildWatch(change WatchChange) (watch.Watch, error) {
	return watch.NewWatch(watch.WatchInput{
		ID: change.WatchID, TenantID: change.TenantID, Name: change.Name, QueryText: change.Query,
		Sources: change.Sources, Languages: change.Languages, IsEnabled: true, CreatedAt: s.clock.Now(),
	})
}

func (s *Service) MatchBatch(ctx context.Context, batch []RawSignal) (MatchReport, error) {
	if err := ctx.Err(); err != nil {
		return MatchReport{}, err
	}
	outcome := s.matchInParallel(s.watches.Matcher(), batch)
	report := MatchReport{MatchedCount: len(outcome.matched), InvalidRecords: outcome.invalid}
	return report, s.publishMatched(ctx, outcome.matched, outcome.increments)
}

func (s *Service) publishMatched(ctx context.Context, matched []MatchedSignal, increments []trend.Increment) error {
	if len(matched) == 0 {
		return nil
	}
	if err := s.publisher.PublishMatched(ctx, matched); err != nil {
		return fmt.Errorf("publishing matched signals: %w", err)
	}
	if err := s.trends.IncrementBuckets(ctx, increments); err != nil {
		return fmt.Errorf("incrementing trend buckets: %w", err)
	}
	return nil
}

func buildIncrements(item signal.Signal, matches []match.Match) []trend.Increment {
	template := trend.Increment{Fingerprint: item.Fingerprint(), Minute: item.ReceivedAt().Truncate(time.Minute)}
	increments := make([]trend.Increment, 0, len(matches))
	for _, found := range matches {
		increments = append(increments, buildWatchIncrements(found, template)...)
	}
	return increments
}

func buildWatchIncrements(found match.Match, template trend.Increment) []trend.Increment {
	increments := make([]trend.Increment, 0, len(found.WatchIDs()))
	for _, watchID := range found.WatchIDs() {
		template.TenantID, template.WatchID = found.TenantID(), watchID
		increments = append(increments, template)
	}
	return increments
}
