package archiving

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

const (
	maximumReplayRange = 31 * 24 * time.Hour
	replayedHeader     = "replayed"
	replayedValue      = "true"
)

var (
	ErrInvalidRange    = errors.New("invalid replay range")
	ErrCorruptedObject = errors.New("corrupted archive object")
)

type BatchStore interface {
	AppendRecords(partition int32, records []ArchivedRecord) int
	ListDueBatches(firstBefore time.Time) []int32
	TakeBatch(partition int32) []ArchivedRecord
	DropPartitions(partitions []int32)
	FindFirstReceivedAt(partition int32) (time.Time, bool)
}

type ObjectWriter interface {
	WriteBatch(ctx context.Context, batch ObjectBatch) error
}

type ObjectReader interface {
	ListBatches(ctx context.Context, hour time.Time) ([]string, error)
	ReadBatch(ctx context.Context, key string) ([]ArchivedRecord, error)
}

type RawPublisher interface {
	PublishRaw(ctx context.Context, record ArchivedRecord) error
}

type Clock interface {
	Now() time.Time
}

type Dependencies struct {
	Batches   BatchStore
	Writer    ObjectWriter
	Reader    ObjectReader
	Publisher RawPublisher
	Clock     Clock
}

type BatchSettings struct {
	MaximumRecords int
	FlushInterval  time.Duration
}

type Service struct {
	dependencies Dependencies
	settings     BatchSettings
}

func NewService(dependencies Dependencies, settings BatchSettings) *Service {
	return &Service{dependencies: dependencies, settings: settings}
}

func (s *Service) ArchiveRecords(ctx context.Context, input ArchiveInput) (map[int32]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	offsets := map[int32]int64{}
	for _, record := range input.Records {
		if record.IsReplayed {
			continue
		}
		if err := s.appendRecord(ctx, input.Partition, record, offsets); err != nil {
			return nil, err
		}
	}
	due := s.dependencies.Batches.ListDueBatches(s.dependencies.Clock.Now().Add(-s.settings.FlushInterval))
	for _, partition := range due {
		if err := s.writeBatch(ctx, partition, offsets); err != nil {
			return nil, err
		}
	}
	return offsets, nil
}

func (s *Service) appendRecord(ctx context.Context, partition int32, record ArchivedRecord, offsets map[int32]int64) error {
	first, isOpen := s.dependencies.Batches.FindFirstReceivedAt(partition)
	if isOpen && !first.Truncate(time.Hour).Equal(record.ReceivedAt.Truncate(time.Hour)) {
		if err := s.writeBatch(ctx, partition, offsets); err != nil {
			return err
		}
	}
	size := s.dependencies.Batches.AppendRecords(partition, []ArchivedRecord{record})
	if size < s.settings.MaximumRecords {
		return nil
	}
	return s.writeBatch(ctx, partition, offsets)
}

func (s *Service) writeBatch(ctx context.Context, partition int32, offsets map[int32]int64) error {
	taken := s.dependencies.Batches.TakeBatch(partition)
	if len(taken) == 0 {
		return nil
	}
	if err := s.dependencies.Writer.WriteBatch(ctx, ObjectBatch{Partition: partition, Records: taken}); err != nil {
		s.dependencies.Batches.AppendRecords(partition, taken)
		return fmt.Errorf("writing archive batch of partition %d: %w", partition, err)
	}
	offsets[partition] = taken[len(taken)-1].Offset + 1
	return nil
}

func (s *Service) RevokePartitions(partitions []int32) {
	s.dependencies.Batches.DropPartitions(partitions)
}

func (s *Service) Replay(ctx context.Context, from, to time.Time) (ReplayReport, error) {
	if err := ctx.Err(); err != nil {
		return ReplayReport{}, err
	}
	if !from.Before(to) || to.Sub(from) > maximumReplayRange {
		return ReplayReport{}, ErrInvalidRange
	}
	report := ReplayReport{}
	window := replayRange{from: from, to: to}
	for hour := from.Truncate(time.Hour); !hour.After(to); hour = hour.Add(time.Hour) {
		if err := s.replayHour(ctx, hour, window, &report); err != nil {
			return report, err
		}
	}
	return report, nil
}

func (s *Service) replayHour(ctx context.Context, hour time.Time, window replayRange, report *ReplayReport) error {
	keys, err := s.dependencies.Reader.ListBatches(ctx, hour)
	if err != nil {
		return fmt.Errorf("listing archive batches: %w", err)
	}
	for _, key := range keys {
		if err := s.replayObject(ctx, key, window, report); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) replayObject(ctx context.Context, key string, window replayRange, report *ReplayReport) error {
	records, err := s.dependencies.Reader.ReadBatch(ctx, key)
	if errors.Is(err, ErrCorruptedObject) {
		report.CorruptedObjects = append(report.CorruptedObjects, key)
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading archive batch %s: %w", key, err)
	}
	report.Objects++
	inside := slices.DeleteFunc(records, func(record ArchivedRecord) bool { return !window.contains(record.ReceivedAt) })
	report.Skipped += len(records) - len(inside)
	slices.SortStableFunc(inside, func(first, second ArchivedRecord) int { return bytes.Compare(first.Key, second.Key) })
	for _, record := range inside {
		if err := s.dependencies.Publisher.PublishRaw(ctx, markReplayed(record)); err != nil {
			return fmt.Errorf("publishing replayed record: %w", err)
		}
		report.Records++
	}
	return nil
}

func markReplayed(record ArchivedRecord) ArchivedRecord {
	headers := maps.Clone(record.Headers)
	if headers == nil {
		headers = map[string]string{}
	}
	headers[replayedHeader] = replayedValue
	record.Headers = headers
	record.IsReplayed = true
	return record
}
