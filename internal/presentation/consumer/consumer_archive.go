package consumer

import (
	"cmp"
	"context"

	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
)

type RecordArchiver interface {
	ArchiveRecords(ctx context.Context, input archiving.ArchiveInput) (map[int32]int64, error)
	RevokePartitions(partitions []int32)
}

type ArchiveHandler struct {
	archiver RecordArchiver
}

func NewArchiveHandler(archiver RecordArchiver) *ArchiveHandler {
	return &ArchiveHandler{archiver: archiver}
}

func (h *ArchiveHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	result := BatchResult{CommitOffsets: map[int32]int64{}}
	if len(records) == 0 {
		return result, h.archivePartition(ctx, archiving.ArchiveInput{}, &result)
	}
	for _, partition := range listPartitions(records) {
		if err := h.archivePartition(ctx, buildArchiveInput(records, partition), &result); err != nil {
			return BatchResult{}, err
		}
	}
	return result, nil
}

func (h *ArchiveHandler) RevokePartitions(partitions []int32) {
	h.archiver.RevokePartitions(partitions)
}

func (h *ArchiveHandler) archivePartition(ctx context.Context, input archiving.ArchiveInput, result *BatchResult) error {
	offsets, err := h.archiver.ArchiveRecords(ctx, input)
	if isPausing(err) {
		if len(input.Records) > 0 {
			result.PausedPartitions = append(result.PausedPartitions, input.Partition)
			result.PauseCause = cmp.Or(result.PauseCause, err)
		}
		return nil
	}
	for partition, offset := range offsets {
		result.CommitOffsets[partition] = offset
	}
	return err
}

func buildArchiveInput(records []Record, partition int32) archiving.ArchiveInput {
	input := archiving.ArchiveInput{Partition: partition}
	for _, record := range records {
		if record.Partition != partition {
			continue
		}
		input.Records = append(input.Records, archiving.ArchivedRecord{
			Partition: record.Partition, Offset: record.Offset, Key: record.Key, Value: record.Value, Headers: record.Headers,
			ReceivedAt: record.Timestamp, IsReplayed: record.Headers[replayedHeader] == "true",
		})
	}
	return input
}
