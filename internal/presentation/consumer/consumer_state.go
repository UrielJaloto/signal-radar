package consumer

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type StateSettings struct {
	Client ClientSettings
	Topic  string
}

type StateReader struct {
	settings  StateSettings
	apply     func(ctx context.Context, records []Record)
	caughtUp  chan struct{}
	once      sync.Once
	outboxIDs map[string]int64
}

type stateClient interface {
	poll(ctx context.Context) []Record
	listPending(ctx context.Context) (map[int32]int64, error)
}

type franzStateClient struct {
	client *kgo.Client
	topic  string
}

func NewStateReader(settings StateSettings, apply func(ctx context.Context, records []Record)) *StateReader {
	return &StateReader{settings: settings, apply: apply, caughtUp: make(chan struct{}), outboxIDs: map[string]int64{}}
}

func (r *StateReader) Run(ctx context.Context) error {
	options, err := buildClientOptions(r.settings.Client)
	if err != nil {
		return err
	}
	options = append(options,
		kgo.ConsumeTopics(r.settings.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	client, err := kgo.NewClient(options...)
	if err != nil {
		return fmt.Errorf("creating kafka state client for %s: %w", r.settings.Topic, err)
	}
	defer client.Close()
	return r.followFrom(ctx, &franzStateClient{client: client, topic: r.settings.Topic})
}

func (r *StateReader) WaitUntilCaughtUp(ctx context.Context) error {
	select {
	case <-r.caughtUp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *StateReader) followFrom(ctx context.Context, client stateClient) error {
	pending, err := client.listPending(ctx)
	if err != nil {
		return fmt.Errorf("listing %s offsets: %w", r.settings.Topic, err)
	}
	r.advance(pending, []Record{})
	for ctx.Err() == nil {
		records := client.poll(ctx)
		if fresh := r.keepFresh(records); len(fresh) > 0 {
			r.apply(ctx, fresh)
		}
		r.advance(pending, records)
	}
	return nil
}

func (r *StateReader) keepFresh(records []Record) []Record {
	fresh := make([]Record, 0, len(records))
	for _, record := range records {
		if !r.isStale(record) {
			fresh = append(fresh, record)
		}
	}
	return fresh
}

func (r *StateReader) isStale(record Record) bool {
	outboxID, err := strconv.ParseInt(record.Headers[outboxIDHeader], 10, 64)
	if err != nil {
		return false
	}
	last, isHeld := r.outboxIDs[string(record.Key)]
	if isHeld && outboxID < last {
		return true
	}
	r.outboxIDs[string(record.Key)] = outboxID
	return false
}

func (r *StateReader) advance(pending map[int32]int64, records []Record) {
	for _, record := range records {
		if end, isPending := pending[record.Partition]; isPending && record.Offset+1 >= end {
			delete(pending, record.Partition)
		}
	}
	if len(pending) == 0 || records == nil {
		r.once.Do(func() { close(r.caughtUp) })
	}
}

func (c *franzStateClient) poll(ctx context.Context) []Record {
	pollContext, cancel := context.WithTimeout(ctx, idlePollWait)
	defer cancel()
	return collectRecords(c.client.PollRecords(pollContext, maximumPollRecords))
}

func (c *franzStateClient) listPending(ctx context.Context) (map[int32]int64, error) {
	admin := kadm.NewClient(c.client)
	starts, startError := admin.ListStartOffsets(ctx, c.topic)
	ends, endError := admin.ListCommittedOffsets(ctx, c.topic)
	if err := errors.Join(startError, endError, starts.Error(), ends.Error()); err != nil {
		return nil, err
	}
	pending := map[int32]int64{}
	ends.Each(func(end kadm.ListedOffset) {
		if start, _ := starts.Lookup(end.Topic, end.Partition); start.Offset < end.Offset {
			pending[end.Partition] = end.Offset
		}
	})
	return pending, nil
}
