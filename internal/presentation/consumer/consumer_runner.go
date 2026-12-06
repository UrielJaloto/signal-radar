package consumer

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	maximumPollRecords = 2000
	idlePollWait       = time.Second
	fetchMaximumBytes  = 16 << 20
	lagPeriod          = 15 * time.Second
	plainRetries       = 5
	commitTimeout      = 10 * time.Second
	poisonReason       = "poison"
	unknownEpoch       = -1
	stalledLagTicks    = 20
)

type GroupSettings struct {
	Client  ClientSettings
	Group   string
	Topic   string
	Backoff func(failures int) time.Duration
	Gate    Gate
}

type ReaderObservers struct {
	Tracer TraceExtractor
	Lag    LagRecorder
	Skips  SkipRecorder
	Logger *slog.Logger
}

type GroupReader struct {
	settings  GroupSettings
	handler   BatchHandler
	observers ReaderObservers
	clock     readerClock
}

type groupClient interface {
	poll(ctx context.Context) []Record
	commitOffsets(ctx context.Context, offsets map[int32]int64) error
	pause(partitions []int32)
	rewindOffsets(offsets map[int32]int64)
	resumePartitions(partitions []int32)
	allowRebalance()
	measureLag(ctx context.Context) map[int32]int64
}

type groupRun struct {
	reader   *GroupReader
	client   groupClient
	paused   []int32
	resume   <-chan time.Time
	failures int
	received bool
	idle     int
}

type franzGroupClient struct {
	client *kgo.Client
	topic  string
	group  string
}

func NewGroupReader(settings GroupSettings, handler BatchHandler, observers ReaderObservers, clock readerClock) *GroupReader {
	return &GroupReader{settings: settings, handler: handler, observers: observers, clock: clock}
}

func (r *GroupReader) Run(ctx context.Context) error {
	client, err := r.connectClient()
	if err != nil {
		return err
	}
	defer client.client.Close()
	return r.consumeFrom(ctx, client)
}

func (r *GroupReader) connectClient() (*franzGroupClient, error) {
	options, err := buildClientOptions(r.settings.Client)
	if err != nil {
		return nil, err
	}
	options = append(options,
		kgo.ConsumerGroup(r.settings.Group), kgo.ConsumeTopics(r.settings.Topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxBytes(fetchMaximumBytes), kgo.Balancers(kgo.CooperativeStickyBalancer()), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.OnPartitionsRevoked(r.revoke), kgo.OnPartitionsLost(r.revoke),
	)
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("creating kafka group client for %s: %w", r.settings.Topic, err)
	}
	return &franzGroupClient{client: client, topic: r.settings.Topic, group: r.settings.Group}, nil
}

func (r *GroupReader) revoke(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	revoker, isRevoker := r.handler.(RevocationHandler)
	if isRevoker && len(revoked[r.settings.Topic]) > 0 {
		revoker.RevokePartitions(revoked[r.settings.Topic])
	}
}

func (r *GroupReader) consumeFrom(ctx context.Context, client groupClient) error {
	if r.settings.Gate != nil {
		if err := r.settings.Gate.WaitUntilCaughtUp(ctx); err != nil {
			return fmt.Errorf("waiting for %s gate: %w", r.settings.Topic, err)
		}
	}
	lagTicks, stopLag := r.clock.NewTicker(lagPeriod)
	defer stopLag()
	run := &groupRun{reader: r, client: client}
	for ctx.Err() == nil {
		if err := run.observe(ctx, lagTicks); err != nil {
			return err
		}
		run.processBatch(ctx, client.poll(ctx))
		client.allowRebalance()
	}
	return nil
}

func (g *groupRun) observe(ctx context.Context, lagTicks <-chan time.Time) error {
	select {
	case <-lagTicks:
		if err := g.recordLag(ctx); err != nil {
			return err
		}
	default:
	}
	select {
	case <-g.resume:
		g.client.resumePartitions(g.paused)
		g.paused, g.resume = nil, nil
	default:
	}
	return nil
}

func (g *groupRun) recordLag(ctx context.Context) error {
	var total int64
	for partition, lag := range g.client.measureLag(ctx) {
		g.reader.observers.Lag.RecordLag(g.reader.settings.Topic, partition, lag)
		total += lag
	}
	g.idle++
	if g.received || total == 0 || len(g.paused) > 0 {
		g.idle = 0
	}
	g.received = false
	if g.idle >= stalledLagTicks {
		return fmt.Errorf("%w: %s has lag %d and received nothing for %d lag checks", ErrConsumerStalled, g.reader.settings.Topic, total, g.idle)
	}
	return nil
}

func (g *groupRun) processBatch(ctx context.Context, records []Record) {
	batchContext := ctx
	if len(records) > 0 {
		g.received = true
		batchContext = g.reader.observers.Tracer.ExtractHeaders(ctx, records[0].Headers)
	}
	result, err := g.retryBatch(batchContext, records)
	if err != nil && ctx.Err() != nil {
		return
	}
	if err != nil {
		result = g.handleEach(batchContext, records)
	}
	commitContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	g.applyResult(commitContext, records, result)
}

func (g *groupRun) retryBatch(ctx context.Context, records []Record) (BatchResult, error) {
	result, err := g.reader.handler.HandleBatch(ctx, records)
	for attempt := 1; err != nil && attempt <= plainRetries && g.wait(ctx, attempt); attempt++ {
		result, err = g.reader.handler.HandleBatch(ctx, records)
	}
	return result, err
}

func (g *groupRun) wait(ctx context.Context, failures int) bool {
	if ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-g.reader.clock.After(g.reader.settings.Backoff(failures)):
		}
	}
	return ctx.Err() == nil
}

func (g *groupRun) handleEach(ctx context.Context, records []Record) BatchResult {
	merged := BatchResult{CommitOffsets: map[int32]int64{}}
	for _, record := range records {
		if slices.Contains(merged.PausedPartitions, record.Partition) {
			continue
		}
		result, err := g.reader.handler.HandleBatch(ctx, []Record{record})
		if err != nil {
			g.skip(ctx, record, err)
			result = BatchResult{CommitOffsets: map[int32]int64{record.Partition: record.Offset + 1}}
		}
		for partition, offset := range result.CommitOffsets {
			merged.CommitOffsets[partition] = offset
		}
		merged.PausedPartitions = append(merged.PausedPartitions, result.PausedPartitions...)
		merged.PauseCause = cmp.Or(merged.PauseCause, result.PauseCause)
	}
	return merged
}

func (g *groupRun) skip(ctx context.Context, record Record, err error) {
	g.reader.observers.Skips.RecordSkipped(record.Topic, poisonReason)
	g.reader.observers.Logger.ErrorContext(ctx, "record skipped after retries",
		"topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err)
}

func (g *groupRun) applyResult(ctx context.Context, records []Record, result BatchResult) {
	if len(result.CommitOffsets) > 0 {
		if err := g.client.commitOffsets(ctx, result.CommitOffsets); err != nil {
			g.reader.observers.Logger.WarnContext(ctx, "committing offsets failed", "topic", g.reader.settings.Topic, "error", err)
		}
	}
	if len(result.PausedPartitions) == 0 {
		if len(records) > 0 && len(g.paused) == 0 {
			g.failures = 0
		}
		return
	}
	g.pause(ctx, records, result)
}

func (g *groupRun) pause(ctx context.Context, records []Record, result BatchResult) {
	g.reader.observers.Logger.WarnContext(ctx, "consumer paused", "topic", g.reader.settings.Topic, "partitions", result.PausedPartitions, "error", result.PauseCause)
	rewind := make(map[int32]int64, len(result.PausedPartitions))
	for _, partition := range result.PausedPartitions {
		rewind[partition] = findFirstUncommitted(records, result.CommitOffsets, partition)
		if !slices.Contains(g.paused, partition) {
			g.paused = append(g.paused, partition)
		}
	}
	g.client.pause(result.PausedPartitions)
	g.client.rewindOffsets(rewind)
	g.failures++
	g.resume = g.reader.clock.After(g.reader.settings.Backoff(g.failures))
}

func findFirstUncommitted(records []Record, commits map[int32]int64, partition int32) int64 {
	if offset, isCommitted := commits[partition]; isCommitted {
		return offset
	}
	first := int64(-1)
	for _, record := range records {
		if record.Partition == partition && (first < 0 || record.Offset < first) {
			first = record.Offset
		}
	}
	return first
}

func (c *franzGroupClient) poll(ctx context.Context) []Record {
	pollContext, cancel := context.WithTimeout(ctx, idlePollWait)
	defer cancel()
	return collectRecords(c.client.PollRecords(pollContext, maximumPollRecords))
}

func (c *franzGroupClient) commitOffsets(ctx context.Context, offsets map[int32]int64) error {
	var commitError error
	c.client.CommitOffsetsSync(ctx, c.buildOffsets(offsets), func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		commitError = err
	})
	return commitError
}

func (c *franzGroupClient) pause(partitions []int32) {
	c.client.PauseFetchPartitions(map[string][]int32{c.topic: partitions})
}

func (c *franzGroupClient) rewindOffsets(offsets map[int32]int64) {
	c.client.SetOffsets(c.buildOffsets(offsets))
}

func (c *franzGroupClient) resumePartitions(partitions []int32) {
	c.client.ResumeFetchPartitions(map[string][]int32{c.topic: partitions})
}

func (c *franzGroupClient) allowRebalance() {
	c.client.AllowRebalance()
}

func (c *franzGroupClient) measureLag(ctx context.Context) map[int32]int64 {
	described, _ := kadm.NewClient(c.client).Lag(ctx, c.group)
	lags := map[int32]int64{}
	for partition, lag := range described[c.group].Lag[c.topic] {
		lags[partition] = lag.Lag
	}
	return lags
}

func (c *franzGroupClient) buildOffsets(offsets map[int32]int64) map[string]map[int32]kgo.EpochOffset {
	partitions := make(map[int32]kgo.EpochOffset, len(offsets))
	for partition, offset := range offsets {
		partitions[partition] = kgo.EpochOffset{Epoch: unknownEpoch, Offset: offset}
	}
	return map[string]map[int32]kgo.EpochOffset{c.topic: partitions}
}
