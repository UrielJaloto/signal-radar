package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
)

type DeadLetterReader struct {
	settings ConnectionSettings
	topic    string
}

type partitionRange struct {
	starts map[int32]kgo.Offset
	ends   map[int32]int64
}

type readRun struct {
	query   deadletter.DeadLetterQuery
	pending map[int32]int64
	visit   func(context.Context, deadletter.DeadLetter) error
}

func NewDeadLetterReader(settings ConnectionSettings, topics TopicNames) DeadLetterReader {
	return DeadLetterReader{settings: settings, topic: topics.DeadLetter}
}

func (r DeadLetterReader) ReadDeadLetters(ctx context.Context, query deadletter.DeadLetterQuery, visit func(context.Context, deadletter.DeadLetter) error) error {
	options, err := BuildClientOptions(r.settings)
	if err != nil {
		return err
	}
	consumer, err := newClient("dead letter", append(options, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{}))...)
	if err != nil {
		return err
	}
	defer consumer.Close()
	bounds, err := r.listRange(ctx, kadm.NewClient(consumer), query)
	if err != nil {
		return err
	}
	consumer.AddConsumePartitions(map[string]map[int32]kgo.Offset{r.topic: bounds.starts})
	run := readRun{query: query, pending: bounds.ends, visit: visit}
	for len(run.pending) > 0 {
		if err := run.visitFetches(ctx, consumer.PollFetches(ctx)); err != nil {
			return err
		}
	}
	return nil
}

func (r DeadLetterReader) listRange(ctx context.Context, admin *kadm.Client, query deadletter.DeadLetterQuery) (partitionRange, error) {
	ends, endError := admin.ListEndOffsets(ctx, r.topic)
	starts, startError := listStartOffsets(ctx, admin, r.topic, query)
	if err := errors.Join(endError, startError); err != nil {
		return partitionRange{}, wrapError("listing dead letter offsets", err)
	}
	return buildPartitionRange(starts, ends)
}

func listStartOffsets(ctx context.Context, admin *kadm.Client, topic string, query deadletter.DeadLetterQuery) (kadm.ListedOffsets, error) {
	if query.From.IsZero() {
		return admin.ListStartOffsets(ctx, topic)
	}
	return admin.ListOffsetsAfterMilli(ctx, query.From.UnixMilli(), topic)
}

func buildPartitionRange(starts, ends kadm.ListedOffsets) (partitionRange, error) {
	bounds := partitionRange{starts: map[int32]kgo.Offset{}, ends: map[int32]int64{}}
	if err := errors.Join(starts.Error(), ends.Error()); err != nil {
		return bounds, wrapError("reading partition offsets", err)
	}
	starts.Each(func(start kadm.ListedOffset) {
		end, _ := ends.Lookup(start.Topic, start.Partition)
		if start.Offset < end.Offset {
			bounds.starts[start.Partition] = kgo.NewOffset().At(start.Offset)
			bounds.ends[start.Partition] = end.Offset
		}
	})
	return bounds, nil
}

func (r *readRun) visitFetches(ctx context.Context, fetches kgo.Fetches) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := fetches.Err0(); err != nil {
		return wrapError("fetching dead letters", err)
	}
	iterator := fetches.RecordIter()
	for !iterator.Done() {
		if err := r.visitRecord(ctx, iterator.Next()); err != nil {
			return err
		}
	}
	return nil
}

func (r *readRun) visitRecord(ctx context.Context, record *kgo.Record) error {
	end, isPending := r.pending[record.Partition]
	if !isPending {
		return nil
	}
	if record.Offset >= end || !r.query.To.IsZero() && record.Timestamp.After(r.query.To) {
		delete(r.pending, record.Partition)
		return nil
	}
	if record.Offset+1 >= end {
		delete(r.pending, record.Partition)
	}
	letter, err := decodeDeadLetter(record)
	if err != nil {
		return err
	}
	return r.visit(ctx, letter)
}

func decodeDeadLetter(record *kgo.Record) (deadletter.DeadLetter, error) {
	message := &eventsv1.MatchedSignal{}
	if err := decodeMessage(record, message); err != nil {
		return deadletter.DeadLetter{}, fmt.Errorf("decoding dead letter at offset %d: %w", record.Offset, err)
	}
	letter := deadletter.DeadLetter{Record: readDeadLetter(message), DeadLetteredAt: record.Timestamp}
	for _, header := range record.Headers {
		if err := readDeadLetterHeader(&letter, header); err != nil {
			return deadletter.DeadLetter{}, err
		}
	}
	return letter, nil
}

func readDeadLetterHeader(letter *deadletter.DeadLetter, header kgo.RecordHeader) error {
	switch header.Key {
	case errorHeader:
		letter.Reason = string(header.Value)
	case attemptsHeader:
		attempts, err := strconv.Atoi(string(header.Value))
		if err != nil {
			return fmt.Errorf("reading attempts header: %w", err)
		}
		letter.Attempts = attempts
	}
	return nil
}
