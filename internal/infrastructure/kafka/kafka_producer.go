package kafka

import (
	"context"
	"fmt"
	"hash/fnv"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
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
	spread     []recordProducer
	propagator tracing.Propagator
}

type RawPublisher struct {
	producer *Producer
	topic    string
	clock    nowReader
	observer rawPublishObserver
	tracked  *checkpoints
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

type TargetPublisher struct {
	producer *Producer
	topic    string
}

type SpikePublisher struct {
	producer *Producer
	topic    string
}

func NewProducer(connection *Connection, propagator tracing.Propagator) *Producer {
	spread := make([]recordProducer, 0, len(connection.producers))
	for _, client := range connection.producers {
		spread = append(spread, client)
	}
	return &Producer{client: connection.client, spread: spread, propagator: propagator}
}

func NewRawPublisher(producer *Producer, topics TopicNames, clock nowReader, observer rawPublishObserver) RawPublisher {
	return RawPublisher{producer: producer, topic: topics.Raw, clock: clock, observer: observer, tracked: newCheckpoints()}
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

func NewTargetPublisher(producer *Producer, topics TopicNames) TargetPublisher {
	return TargetPublisher{producer: producer, topic: topics.Targets}
}

func (p TargetPublisher) PublishTargets(ctx context.Context, targets []target.Target) error {
	outgoing := make([]outgoingRecord, 0, len(targets))
	for _, published := range targets {
		outgoing = append(outgoing, outgoingRecord{topic: p.topic, key: published.Key(), message: buildTargetChangeMessage(published.Snapshot())})
	}
	return p.producer.produce(ctx, outgoing...)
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
	tracked := p.tracked.track(raw.Source)
	p.producer.produceAsync(ctx, records[0], func(err error) {
		if err != nil {
			p.tracked.settle(raw.Source, tracked, wrapError("producing raw signal", err))
			return
		}
		p.observer.ObserveProducerLatency(p.topic, p.clock.Now().Sub(started))
		p.observer.CountIngested(raw.Source)
		p.tracked.settle(raw.Source, tracked, nil)
	})
	return nil
}

func (p RawPublisher) Checkpoint(source string) <-chan error {
	return p.tracked.seal(source)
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
	headers := []kgo.RecordHeader{replayedFlag}
	if contentType, isTyped := archived.Headers[contentTypeHeader]; isTyped {
		headers = append(headers, kgo.RecordHeader{Key: contentTypeHeader, Value: []byte(contentType)})
	}
	record := &kgo.Record{Topic: p.topics.Raw, Key: archived.Key, Value: archived.Value, Headers: headers}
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

func (p *Producer) spreadClients() []recordProducer {
	if len(p.spread) == 0 {
		return []recordProducer{p.client}
	}
	return p.spread
}

func (p *Producer) pickClient(key []byte) recordProducer {
	clients := p.spreadClients()
	if len(clients) == 1 {
		return clients[0]
	}
	return clients[(hashKey(key)&0x7fffffff)%uint32(len(clients))]
}

func hashKey(key []byte) uint32 {
	hash := fnv.New32a()
	_, _ = hash.Write(key)
	return hash.Sum32()
}

func (p *Producer) produceAsync(ctx context.Context, record *kgo.Record, done func(error)) {
	spanContext, end := tracing.StartSpan(ctx, "kafka produce")
	record.Headers = append(record.Headers, buildHeaders(p.propagator.InjectHeaders(spanContext))...)
	p.pickClient(record.Key).Produce(ctx, record, func(_ *kgo.Record, err error) {
		end(err)
		done(err)
	})
}

func encodeRecords(outgoing []outgoingRecord) ([]*kgo.Record, error) {
	records := make([]*kgo.Record, 0, len(outgoing))
	for _, item := range outgoing {
		value, err := encodeMessage(item.message)
		if err != nil {
			return nil, fmt.Errorf("encoding %s record: %w", item.topic, err)
		}
		headers := append([]kgo.RecordHeader{protobufHeader}, item.headers...)
		records = append(records, &kgo.Record{Topic: item.topic, Key: []byte(item.key), Value: value, Headers: headers})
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
