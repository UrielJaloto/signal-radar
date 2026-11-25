package trending

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
)

const (
	activeWatchWindow  = 10 * time.Minute
	spikeHistoryWindow = 370 * time.Minute
)

var (
	ErrMissingTenant = errors.New("missing tenant")
	ErrMissingWatch  = errors.New("missing watch")
)

type BucketStore interface {
	ReadBuckets(ctx context.Context, query BucketQuery) (map[time.Time]int64, error)
	ListActiveWatches(ctx context.Context, since time.Time) ([]ActiveWatch, error)
	IsSpikePublished(ctx context.Context, watch ActiveWatch, hour time.Time) (bool, error)
	RecordSpikePublished(ctx context.Context, watch ActiveWatch, hour time.Time) error
}

type SpikePublisher interface {
	PublishSpike(ctx context.Context, spike Spike) error
}

type Clock interface {
	Now() time.Time
}

type Service struct {
	buckets   BucketStore
	publisher SpikePublisher
	clock     Clock
}

func NewService(buckets BucketStore, publisher SpikePublisher, clock Clock) *Service {
	return &Service{buckets: buckets, publisher: publisher, clock: clock}
}

func (s *Service) ReadSeries(ctx context.Context, input SeriesInput) ([]SeriesPoint, error) {
	if err := validateSeriesInput(ctx, input); err != nil {
		return nil, err
	}
	layout, err := trend.ResolveBucketLayout(input.Window)
	if err != nil {
		return nil, err
	}
	now := s.clock.Now()
	query := BucketQuery{TenantID: input.TenantID, WatchID: input.WatchID, From: now.Add(-layout.Span()), To: now}
	minuteCounts, err := s.buckets.ReadBuckets(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("reading trend buckets: %w", err)
	}
	return toSeriesPoints(layout.BuildSeries(minuteCounts, now)), nil
}

func validateSeriesInput(ctx context.Context, input SeriesInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if input.TenantID == "" {
		return ErrMissingTenant
	}
	if input.WatchID == "" {
		return ErrMissingWatch
	}
	return nil
}

func (s *Service) PublishSpikes(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	now := s.clock.Now()
	active, err := s.buckets.ListActiveWatches(ctx, now.Add(-activeWatchWindow))
	if err != nil {
		return 0, fmt.Errorf("listing active watches: %w", err)
	}
	published := 0
	for _, candidate := range active {
		isPublished, err := s.publishSpike(ctx, candidate, now)
		if err != nil {
			return published, err
		}
		if isPublished {
			published++
		}
	}
	return published, nil
}

func (s *Service) publishSpike(ctx context.Context, candidate ActiveWatch, now time.Time) (bool, error) {
	minuteCounts, err := s.buckets.ReadBuckets(ctx, BucketQuery{
		TenantID: candidate.TenantID, WatchID: candidate.WatchID, From: now.Add(-spikeHistoryWindow), To: now,
	})
	if err != nil {
		return false, fmt.Errorf("reading trend buckets: %w", err)
	}
	detected, isSpike := trend.DetectSpike(candidate.WatchID, minuteCounts, now)
	if !isSpike {
		return false, nil
	}
	hour := now.Truncate(time.Hour)
	isRecorded, err := s.buckets.IsSpikePublished(ctx, candidate, hour)
	if err != nil {
		return false, fmt.Errorf("checking published spike: %w", err)
	}
	if isRecorded {
		return false, nil
	}
	if err := s.publisher.PublishSpike(ctx, toSpike(candidate.TenantID, hour, detected)); err != nil {
		return false, fmt.Errorf("publishing spike: %w", err)
	}
	if err := s.buckets.RecordSpikePublished(ctx, candidate, hour); err != nil {
		return false, fmt.Errorf("recording published spike: %w", err)
	}
	return true, nil
}
