package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
)

const outboxIDHeader = "outbox-id"

type EventPublisher struct {
	client     *kgo.Client
	topics     TopicNames
	propagator tracing.Propagator
}

func NewEventPublisher(settings ConnectionSettings, topics TopicNames, propagator tracing.Propagator) (*EventPublisher, error) {
	options, err := BuildClientOptions(settings)
	if err != nil {
		return nil, err
	}
	options = append(options, kgo.TransactionalID(topics.PrefixName(outboxTransaction)), kgo.RequiredAcks(kgo.AllISRAcks()))
	client, err := newClient("outbox", options...)
	if err != nil {
		return nil, err
	}
	return &EventPublisher{client: client, topics: topics, propagator: propagator}, nil
}

func (p *EventPublisher) PublishEvents(ctx context.Context, events []outbox.OutboxEvent) error {
	records := make([]*kgo.Record, 0, len(events))
	for _, event := range events {
		record, err := p.buildRecord(event)
		if err != nil {
			return err
		}
		records = append(records, record)
	}
	if err := p.client.BeginTransaction(); err != nil {
		return wrapError("beginning outbox transaction", err)
	}
	traceHeaders := buildHeaders(p.propagator.InjectHeaders(ctx))
	for _, record := range records {
		record.Headers = append(record.Headers, traceHeaders...)
	}
	produceError := p.client.ProduceSync(ctx, records...).FirstErr()
	commit := kgo.TryCommit
	if produceError != nil {
		commit = kgo.TryAbort
	}
	return wrapError("publishing outbox events", errors.Join(produceError, p.client.EndTransaction(ctx, commit)))
}

func (p *EventPublisher) Close(context.Context) error {
	p.client.Close()
	return nil
}

func (p *EventPublisher) buildRecord(event outbox.OutboxEvent) (*kgo.Record, error) {
	header := kgo.RecordHeader{Key: outboxIDHeader, Value: []byte(strconv.FormatInt(event.ID, 10))}
	record := &kgo.Record{Topic: event.Topic, Key: []byte(event.Key), Headers: []kgo.RecordHeader{header}}
	if event.IsTombstone {
		return record, nil
	}
	var message proto.Message = buildRuleChangeMessage(event.Rule)
	if event.Topic == p.topics.Watches {
		message = buildWatchChangeMessage(event.Watch)
	}
	value, err := encodeMessage(message)
	if err != nil {
		return nil, fmt.Errorf("encoding outbox event %d: %w", event.ID, err)
	}
	record.Value = value
	record.Headers = append(record.Headers, protobufHeader)
	return record, nil
}
