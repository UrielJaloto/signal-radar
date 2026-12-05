package kafka

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const (
	replayedHeader = "replayed"
	errorHeader    = "error"
	attemptsHeader = "attempts"
)

var (
	encoding     = protojson.MarshalOptions{UseProtoNames: true}
	replayedFlag = kgo.RecordHeader{Key: replayedHeader, Value: []byte("true")}
)

type outgoingRecord struct {
	topic   string
	key     string
	message proto.Message
	headers []kgo.RecordHeader
}

type recordProducer interface {
	ProduceSync(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults
	Produce(ctx context.Context, record *kgo.Record, promise func(*kgo.Record, error))
	Flush(ctx context.Context) error
}

type rawPublishObserver interface {
	ObserveProducerLatency(topic string, latency time.Duration)
	CountIngested(source string)
}

type nowReader interface {
	Now() time.Time
}

type Producer struct {
	client     recordProducer
	propagator tracing.Propagator
}

type RawPublisher struct {
	producer *Producer
	topic    string
	clock    nowReader
	observer rawPublishObserver
	failures *sourceFailures
}

type sourceFailures struct {
	mutex    sync.Mutex
	bySource map[string]error
}

type MatchedPublisher struct {
	producer *Producer
	topic    string
}

type EnrichedPublisher struct {
	producer *Producer
	topic    string
}

type DeadLetterPublisher struct {
	producer *Producer
	topic    string
}

type ReplayPublisher struct {
	producer *Producer
	topics   TopicNames
}

type RuleFailurePublisher struct {
	producer *Producer
	topic    string
	clock    nowReader
}

type SpikePublisher struct {
	producer *Producer
	topic    string
}

func NewProducer(connection *Connection, propagator tracing.Propagator) *Producer {
	return &Producer{client: connection.client, propagator: propagator}
}

func NewRawPublisher(producer *Producer, topics TopicNames, clock nowReader, observer rawPublishObserver) RawPublisher {
	return RawPublisher{producer: producer, topic: topics.Raw, clock: clock, observer: observer, failures: &sourceFailures{bySource: map[string]error{}}}
}

func NewMatchedPublisher(producer *Producer, topics TopicNames) MatchedPublisher {
	return MatchedPublisher{producer: producer, topic: topics.Matched}
}

func NewEnrichedPublisher(producer *Producer, topics TopicNames) EnrichedPublisher {
	return EnrichedPublisher{producer: producer, topic: topics.Enriched}
}

func NewDeadLetterPublisher(producer *Producer, topics TopicNames) DeadLetterPublisher {
	return DeadLetterPublisher{producer: producer, topic: topics.DeadLetter}
}

func NewReplayPublisher(producer *Producer, topics TopicNames) ReplayPublisher {
	return ReplayPublisher{producer: producer, topics: topics}
}

func NewRuleFailurePublisher(producer *Producer, topics TopicNames, clock nowReader) RuleFailurePublisher {
	return RuleFailurePublisher{producer: producer, topic: topics.RuleFailures, clock: clock}
}

func NewSpikePublisher(producer *Producer, topics TopicNames) SpikePublisher {
	return SpikePublisher{producer: producer, topic: topics.Spikes}
}

func (p RawPublisher) PublishRaw(ctx context.Context, raw ingestion.RawSignal) error {
	records, err := encodeRecords([]outgoingRecord{{topic: p.topic, key: raw.Source + ":" + raw.ExternalID, message: buildRawMessage(raw)}})
	if err != nil {
		return err
	}
	started := p.clock.Now()
	p.producer.produceAsync(ctx, records[0], func(err error) {
		if err != nil {
			p.failures.record(raw.Source, wrapError("producing raw signal", err))
			return
		}
		p.observer.ObserveProducerLatency(p.topic, p.clock.Now().Sub(started))
		p.observer.CountIngested(raw.Source)
	})
	return nil
}

func (p RawPublisher) AwaitPublished(ctx context.Context, source string) error {
	if err := p.producer.client.Flush(ctx); err != nil {
		return wrapError("flushing raw signals", err)
	}
	return p.failures.take(source)
}

func (f *sourceFailures) record(source string, err error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.bySource[source] == nil {
		f.bySource[source] = err
	}
}

func (f *sourceFailures) take(source string) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	err := f.bySource[source]
	delete(f.bySource, source)
	return err
}

func (p MatchedPublisher) PublishMatched(ctx context.Context, matched []matching.MatchedSignal) error {
	outgoing := make([]outgoingRecord, 0, len(matched))
	for _, signal := range matched {
		outgoing = append(outgoing, outgoingRecord{topic: p.topic, key: signal.Signal.Fingerprint, message: buildMatchedMessage(signal)})
	}
	return p.producer.produce(ctx, outgoing...)
}

func (p EnrichedPublisher) PublishEnriched(ctx context.Context, enriched []enrichment.EnrichedSignal) error {
	outgoing := make([]outgoingRecord, 0, len(enriched))
	for _, signal := range enriched {
		key := signal.TenantID + ":" + signal.Signal.Fingerprint
		outgoing = append(outgoing, outgoingRecord{topic: p.topic, key: key, message: buildEnrichedMessage(signal)})
	}
	return p.producer.produce(ctx, outgoing...)
}

func (p DeadLetterPublisher) PublishDeadLetter(ctx context.Context, letter enrichment.DeadLetter) error {
	headers := []kgo.RecordHeader{{Key: errorHeader, Value: []byte(letter.Reason)}, {Key: attemptsHeader, Value: []byte(strconv.Itoa(letter.Attempts))}}
	return p.producer.produce(ctx, outgoingRecord{
		topic: p.topic, key: letter.Record.Signal.Fingerprint, message: buildDeadLetterMessage(letter), headers: headers,
	})
}

func (p ReplayPublisher) PublishRaw(ctx context.Context, archived archiving.ArchivedRecord) error {
	record := &kgo.Record{Topic: p.topics.Raw, Key: archived.Key, Value: archived.Value, Headers: []kgo.RecordHeader{replayedFlag}}
	return p.producer.produceRecords(ctx, []*kgo.Record{record})
}

func (p ReplayPublisher) PublishMatched(ctx context.Context, matched []deadletter.MatchedSignal) error {
	outgoing := make([]outgoingRecord, 0, len(matched))
	for _, signal := range matched {
		outgoing = append(outgoing, outgoingRecord{
			topic: p.topics.Matched, key: signal.Signal.Fingerprint, message: buildReplayedMessage(signal), headers: []kgo.RecordHeader{replayedFlag},
		})
	}
	return p.producer.produce(ctx, outgoing...)
}

func (p RuleFailurePublisher) PublishRuleFailure(ctx context.Context, failure alerting.RuleFailure) error {
	message := buildRuleFailureMessage(failure, p.clock.Now())
	return p.producer.produce(ctx, outgoingRecord{topic: p.topic, key: failure.TenantID + ":" + failure.RuleID, message: message})
}

func (p SpikePublisher) PublishSpike(ctx context.Context, spike trending.Spike) error {
	return p.producer.produce(ctx, outgoingRecord{topic: p.topic, key: spike.TenantID + ":" + spike.WatchID, message: buildSpikeMessage(spike)})
}

func (p *Producer) produce(ctx context.Context, outgoing ...outgoingRecord) error {
	records, err := encodeRecords(outgoing)
	if err != nil {
		return err
	}
	return p.produceRecords(ctx, records)
}

func (p *Producer) produceRecords(ctx context.Context, records []*kgo.Record) error {
	ctx, end := tracing.StartSpan(ctx, "kafka produce")
	traceHeaders := buildHeaders(p.propagator.InjectHeaders(ctx))
	for _, record := range records {
		record.Headers = append(record.Headers, traceHeaders...)
	}
	err := wrapError("producing records", p.client.ProduceSync(ctx, records...).FirstErr())
	end(err)
	return err
}

func (p *Producer) produceAsync(ctx context.Context, record *kgo.Record, done func(error)) {
	spanContext, end := tracing.StartSpan(ctx, "kafka produce")
	record.Headers = append(record.Headers, buildHeaders(p.propagator.InjectHeaders(spanContext))...)
	p.client.Produce(ctx, record, func(_ *kgo.Record, err error) {
		end(err)
		done(err)
	})
}

func encodeRecords(outgoing []outgoingRecord) ([]*kgo.Record, error) {
	records := make([]*kgo.Record, 0, len(outgoing))
	for _, item := range outgoing {
		value, err := encoding.Marshal(item.message)
		if err != nil {
			return nil, fmt.Errorf("encoding %s record: %w", item.topic, err)
		}
		records = append(records, &kgo.Record{Topic: item.topic, Key: []byte(item.key), Value: value, Headers: item.headers})
	}
	return records, nil
}

func buildHeaders(values map[string]string) []kgo.RecordHeader {
	headers := make([]kgo.RecordHeader, 0, len(values))
	for name, value := range values {
		headers = append(headers, kgo.RecordHeader{Key: name, Value: []byte(value)})
	}
	return headers
}
