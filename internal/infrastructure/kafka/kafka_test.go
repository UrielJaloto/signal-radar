package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const testBufferedRecords = 100

var (
	publishedAt = time.Date(2026, 3, 14, 9, 30, 0, 0, time.UTC)
	receivedAt  = publishedAt.Add(2 * time.Second)
	matchedAt   = publishedAt.Add(3 * time.Second)
	exampleRaw  = ingestion.RawSignal{
		Source: "hackernews", ExternalID: "41234567", Fingerprint: "9f2c1a", URL: "https://news.ycombinator.com/item?id=41234567",
		AuthorHandle: "pg", Language: "en", Text: "Show HN: a Go radar", Times: ingestion.SignalTimes{PublishedAt: publishedAt, ReceivedAt: receivedAt},
	}
	exampleRawMessage = &eventsv1.RawSignal{
		Version: 1, Source: "hackernews", ExternalId: "41234567", Fingerprint: "9f2c1a", Url: "https://news.ycombinator.com/item?id=41234567",
		AuthorHandle: "pg", Language: "en", Text: "Show HN: a Go radar",
		PublishedAt: timestamppb.New(publishedAt), ReceivedAt: timestamppb.New(receivedAt),
	}
	exampleMatches        = []*eventsv1.TenantMatch{{TenantId: "tenant-1", WatchIds: []string{"watch-1", "watch-2"}}}
	exampleMatchedMessage = &eventsv1.MatchedSignal{
		Version: 1, Signal: exampleRawMessage, Matches: exampleMatches, MatchedAt: timestamppb.New(matchedAt),
	}
	errBroker = errors.New("broker refused")
)

type fixedClock struct{ moment time.Time }

func (c fixedClock) Now() time.Time { return c.moment }

type recordingClient struct {
	records []*kgo.Record
	err     error
}

func (c *recordingClient) Produce(_ context.Context, record *kgo.Record, promise func(*kgo.Record, error)) {
	c.records = append(c.records, record)
	promise(record, c.err)
}

type publishObserver struct {
	ticks     int
	latencies map[string][]time.Duration
	ingested  map[string]int
}

func newPublishObserver() *publishObserver {
	return &publishObserver{latencies: map[string][]time.Duration{}, ingested: map[string]int{}}
}

func (o *publishObserver) Now() time.Time {
	o.ticks++
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).Add(time.Duration(o.ticks) * time.Millisecond)
}

func (o *publishObserver) ObserveProducerLatency(topic string, latency time.Duration) {
	o.latencies[topic] = append(o.latencies[topic], latency)
}

func (o *publishObserver) CountIngested(source string) {
	o.ingested[source]++
}

func newRawPublisherDoubles() (RawPublisher, *recordingClient, *publishObserver) {
	producer, client := newRecordingProducer()
	observer := newPublishObserver()
	return NewRawPublisher(producer, NewTopicNames(""), observer, observer), client, observer
}

func (c *recordingClient) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	c.records = append(c.records, records...)
	results := make(kgo.ProduceResults, 0, len(records))
	for _, record := range records {
		results = append(results, kgo.ProduceResult{Record: record, Err: c.err})
	}
	return results
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

var _ net.Error = timeoutError{}

func newRecordingProducer() (*Producer, *recordingClient) {
	client := &recordingClient{}
	return &Producer{client: client, propagator: tracing.NewPropagator()}, client
}

func decodeSingle(t *testing.T, client *recordingClient, message proto.Message) *kgo.Record {
	t.Helper()
	if len(client.records) != 1 {
		t.Fatalf("records = %d, want 1", len(client.records))
	}
	if err := decodeMessage(client.records[0], message); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return client.records[0]
}

func requireMessage(t *testing.T, got, want proto.Message) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Fatalf("message = %v, want %v", got, want)
	}
}

func readHeader(record *kgo.Record, key string) (string, bool) {
	for _, header := range record.Headers {
		if header.Key == key {
			return string(header.Value), true
		}
	}
	return "", false
}

func exampleMatched() matching.MatchedSignal {
	return matching.MatchedSignal{
		Signal: matching.RawSignal(exampleRaw), MatchedAt: matchedAt,
		Matches: []matching.TenantMatch{{TenantID: "tenant-1", WatchIDs: []string{"watch-1", "watch-2"}}},
	}
}

func TestNewConnection_RefusesWithoutTLS(t *testing.T) {
	if _, err := NewConnection(ConnectionSettings{Brokers: []string{"localhost:19093"}}); !errors.Is(err, ErrMissingTLS) {
		t.Fatalf("error = %v, want ErrMissingTLS", err)
	}
	if _, err := NewEventPublisher(ConnectionSettings{}, NewTopicNames(""), tracing.NewPropagator()); !errors.Is(err, ErrMissingTLS) {
		t.Fatalf("event publisher error = %v", err)
	}
	reader := NewDeadLetterReader(ConnectionSettings{}, NewTopicNames(""))
	if err := reader.ReadDeadLetters(context.Background(), deadletter.DeadLetterQuery{}, nil); !errors.Is(err, ErrMissingTLS) {
		t.Fatalf("reader error = %v", err)
	}
}

func TestNewConnection_RefusesInvalidBroker(t *testing.T) {
	settings := ConnectionSettings{Brokers: []string{"host:notaport"}, TLS: &tls.Config{}, MaximumBufferedRecords: testBufferedRecords, Compression: "snappy"}
	if _, err := NewConnection(settings); err == nil || !strings.Contains(err.Error(), "creating kafka producer client") {
		t.Fatalf("error = %v", err)
	}
	if _, err := NewEventPublisher(settings, NewTopicNames(""), tracing.NewPropagator()); err == nil {
		t.Fatal("event publisher accepted an invalid broker")
	}
	if err := NewDeadLetterReader(settings, NewTopicNames("")).ReadDeadLetters(context.Background(), deadletter.DeadLetterQuery{}, nil); err == nil {
		t.Fatal("reader accepted an invalid broker")
	}
}

func TestNewConnection_Name(t *testing.T) {
	connection, err := NewConnection(ConnectionSettings{Brokers: []string{"localhost:1"}, TLS: &tls.Config{}, MaximumBufferedRecords: testBufferedRecords, Compression: "snappy"})
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	defer connection.client.Close()
	if connection.Name() != "kafka" {
		t.Fatalf("name = %q", connection.Name())
	}
}

func TestNewTopicNames_Prefix(t *testing.T) {
	topics := NewTopicNames("run1.")
	got := []string{topics.Raw, topics.Matched, topics.DeadLetter, topics.Enriched, topics.Watches, topics.AlertRules, topics.RuleFailures, topics.Spikes, topics.Targets}
	want := []string{
		"run1.signals.raw", "run1.signals.matched", "run1.signals.matched.dlq", "run1.signals.enriched",
		"run1.catalog.watches", "run1.catalog.alert-rules", "run1.alerting.rule-failures", "run1.trends.spikes", "run1.catalog.targets",
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("topic %d = %q, want %q", index, got[index], want[index])
		}
	}
	if name := topics.PrefixName("radar-match"); name != "run1.radar-match" {
		t.Fatalf("prefixed name = %q", name)
	}
}

func TestRawPublisher_DecodesExample(t *testing.T) {
	publisher, client, observer := newRawPublisherDoubles()
	if err := publisher.PublishRaw(context.Background(), exampleRaw); err != nil {
		t.Fatalf("error = %v", err)
	}
	if err := <-publisher.Checkpoint(exampleRaw.Source); err != nil {
		t.Fatalf("checkpoint error = %v", err)
	}
	if observer.ingested[exampleRaw.Source] != 1 || !slices.Equal(observer.latencies["signals.raw"], []time.Duration{time.Millisecond}) {
		t.Fatalf("ingested = %v, latencies = %v", observer.ingested, observer.latencies)
	}
	decoded := &eventsv1.RawSignal{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, exampleRawMessage)
	if record.Topic != "signals.raw" || string(record.Key) != "hackernews:41234567" {
		t.Fatalf("topic %q key %q", record.Topic, record.Key)
	}
}

func TestMatchedPublisher_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	if err := NewMatchedPublisher(producer, NewTopicNames("")).PublishMatched(context.Background(), []matching.MatchedSignal{exampleMatched()}); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.MatchedSignal{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, exampleMatchedMessage)
	if string(record.Key) != "9f2c1a" {
		t.Fatalf("key = %q", record.Key)
	}
}

func TestEnrichedPublisher_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	classifiedAt := matchedAt.Add(time.Second)
	enriched := enrichment.EnrichedSignal{
		TenantID: "tenant-1", WatchIDs: []string{"watch-1"}, Signal: enrichment.RawSignal(exampleRaw), MatchedAt: matchedAt,
		Classification: enrichment.ClassificationResponse{
			Topics: []string{"go"}, Sentiment: "positive", IsJobPosting: true, Summary: "A radar in Go.", Language: "en",
			Classifier: "ollama/llama3", ClassifiedAt: classifiedAt,
		},
	}
	if err := NewEnrichedPublisher(producer, NewTopicNames("")).PublishEnriched(context.Background(), []enrichment.EnrichedSignal{enriched}); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.EnrichedSignal{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, &eventsv1.EnrichedSignal{
		Version: 1, TenantId: "tenant-1", WatchIds: []string{"watch-1"}, Signal: exampleRawMessage, MatchedAt: timestamppb.New(matchedAt),
		Classification: &eventsv1.Classification{Topics: []string{"go"}, Sentiment: "positive", IsJobPosting: true, Summary: "A radar in Go.", Language: "en"},
		ClassifiedAt:   timestamppb.New(classifiedAt), Classifier: "ollama/llama3",
	})
	if string(record.Key) != "tenant-1:9f2c1a" {
		t.Fatalf("key = %q", record.Key)
	}
}

func TestDeadLetterPublisher_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	matched := exampleMatched()
	letter := enrichment.DeadLetter{
		Record: enrichment.MatchedSignal{
			Version: 1, Signal: enrichment.RawSignal(matched.Signal), MatchedAt: matchedAt,
			Matches: []enrichment.TenantMatch{{TenantID: "tenant-1", WatchIDs: []string{"watch-1", "watch-2"}}},
		},
		Reason: "classifier returned invalid json", Attempts: 5,
	}
	if err := NewDeadLetterPublisher(producer, NewTopicNames("")).PublishDeadLetter(context.Background(), letter); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.MatchedSignal{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, exampleMatchedMessage)
	reason, _ := readHeader(record, errorHeader)
	attempts, _ := readHeader(record, attemptsHeader)
	if record.Topic != "signals.matched.dlq" || reason != letter.Reason || attempts != "5" {
		t.Fatalf("topic %q reason %q attempts %q", record.Topic, reason, attempts)
	}
}

func TestReplayPublisher_PublishMatched_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	matched := deadletter.MatchedSignal{
		Version: 1, Signal: deadletter.RawSignal(exampleRaw), MatchedAt: matchedAt,
		Matches: []deadletter.TenantMatch{{TenantID: "tenant-1", WatchIDs: []string{"watch-1", "watch-2"}}},
	}
	if err := NewReplayPublisher(producer, NewTopicNames("")).PublishMatched(context.Background(), []deadletter.MatchedSignal{matched}); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.MatchedSignal{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, exampleMatchedMessage)
	if flag, _ := readHeader(record, replayedHeader); flag != "true" || record.Topic != "signals.matched" {
		t.Fatalf("topic %q replayed %q", record.Topic, flag)
	}
}

func TestReplayPublisher_PublishRaw_KeepsArchivedBytes(t *testing.T) {
	producer, client := newRecordingProducer()
	archived := archiving.ArchivedRecord{Key: []byte("hackernews:1"), Value: []byte(`{"version":1}`), Headers: map[string]string{contentTypeHeader: protobufContentType, "traceparent": "x"}}
	if err := NewReplayPublisher(producer, NewTopicNames("")).PublishRaw(context.Background(), archived); err != nil {
		t.Fatalf("error = %v", err)
	}
	record := client.records[0]
	flag, _ := readHeader(record, replayedHeader)
	if contentType, _ := readHeader(record, contentTypeHeader); contentType != protobufContentType {
		t.Fatalf("content type = %q", contentType)
	}
	if record.Topic != "signals.raw" || string(record.Key) != "hackernews:1" || string(record.Value) != `{"version":1}` || flag != "true" {
		t.Fatalf("record = %+v", record)
	}
}

func TestRuleFailurePublisher_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	publisher := NewRuleFailurePublisher(producer, NewTopicNames(""), fixedClock{moment: matchedAt})
	if err := publisher.PublishRuleFailure(context.Background(), alerting.RuleFailure{TenantID: "tenant-1", RuleID: "rule-1"}); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.RuleFailure{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, &eventsv1.RuleFailure{Version: 1, TenantId: "tenant-1", RuleId: "rule-1", ReportedAt: timestamppb.New(matchedAt)})
	if string(record.Key) != "tenant-1:rule-1" {
		t.Fatalf("key = %q", record.Key)
	}
}

func TestSpikePublisher_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	spike := trending.Spike{TenantID: "tenant-1", WatchID: "watch-1", Hour: publishedAt, RecentCount: 42, BaselineAverage: 6.5, DetectedAt: matchedAt}
	if err := NewSpikePublisher(producer, NewTopicNames("")).PublishSpike(context.Background(), spike); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.Spike{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, &eventsv1.Spike{
		Version: 1, TenantId: "tenant-1", WatchId: "watch-1", Hour: timestamppb.New(publishedAt), RecentCount: 42, BaselineAverage: 6.5,
		DetectedAt: timestamppb.New(matchedAt),
	})
	if string(record.Key) != "tenant-1:watch-1" {
		t.Fatalf("key = %q", record.Key)
	}
}

func TestTargetPublisher_DecodesExample(t *testing.T) {
	producer, client := newRecordingProducer()
	published, err := target.NewTarget(target.FormatLever, "acme", target.OriginDiscovered)
	if err != nil {
		t.Fatal(err)
	}
	if err := NewTargetPublisher(producer, NewTopicNames("")).PublishTargets(context.Background(), []target.Target{published}); err != nil {
		t.Fatalf("error = %v", err)
	}
	decoded := &eventsv1.TargetChange{}
	record := decodeSingle(t, client, decoded)
	requireMessage(t, decoded, &eventsv1.TargetChange{Version: 1, Format: "lever", Reference: "acme", Origin: "discovered", State: "candidate"})
	if string(record.Key) != published.Key() || record.Topic != "catalog.targets" {
		t.Fatalf("record = %s %q", record.Topic, record.Key)
	}
}

func TestSpikePublisher_RefusesInvalidText(t *testing.T) {
	producer, client := newRecordingProducer()
	spike := trending.Spike{TenantID: "tenant-1", WatchID: "\xff", Hour: publishedAt, DetectedAt: matchedAt}
	err := NewSpikePublisher(producer, NewTopicNames("")).PublishSpike(context.Background(), spike)
	if err == nil || !strings.Contains(err.Error(), "encoding") || len(client.records) != 0 {
		t.Fatalf("error = %v, records = %d", err, len(client.records))
	}
}

func TestProducer_RefusesInvalidText(t *testing.T) {
	publisher, client, _ := newRawPublisherDoubles()
	invalid := exampleRaw
	invalid.Text = "\xff"
	err := publisher.PublishRaw(context.Background(), invalid)
	if err == nil || !strings.Contains(err.Error(), "encoding signals.raw record") || len(client.records) != 0 {
		t.Fatalf("error = %v, records = %d", err, len(client.records))
	}
}

func TestRawPublisher_Checkpoint_ReportsTheFirstFailureOfThatSourceOnly(t *testing.T) {
	publisher, client, observer := newRawPublisherDoubles()
	client.err = errBroker
	if err := publisher.PublishRaw(context.Background(), exampleRaw); err != nil {
		t.Fatalf("publish error = %v", err)
	}
	client.err = timeoutError{}
	_ = publisher.PublishRaw(context.Background(), exampleRaw)
	if err := <-publisher.Checkpoint("feed"); err != nil {
		t.Fatalf("other source error = %v", err)
	}
	err := <-publisher.Checkpoint(exampleRaw.Source)
	var unavailable *resilience.UnavailableError
	if !errors.Is(err, errBroker) || errors.As(err, &unavailable) {
		t.Fatalf("error = %v", err)
	}
	if err := <-publisher.Checkpoint(exampleRaw.Source); err != nil {
		t.Fatalf("next checkpoint error = %v", err)
	}
	if len(observer.ingested) != 0 || len(observer.latencies) != 0 {
		t.Fatalf("failed records observed: %v %v", observer.ingested, observer.latencies)
	}
}

func TestRawPublisher_Checkpoint_MarksATimeoutUnavailable(t *testing.T) {
	publisher, client, _ := newRawPublisherDoubles()
	client.err = timeoutError{}
	_ = publisher.PublishRaw(context.Background(), exampleRaw)
	var unavailable *resilience.UnavailableError
	if err := <-publisher.Checkpoint(exampleRaw.Source); !errors.As(err, &unavailable) || unavailable.Dependency != "kafka" {
		t.Fatalf("error = %v", err)
	}
}

func TestCheckpoints_AcknowledgeEpochsInOrderOnceEveryEarlierRecordSettled(t *testing.T) {
	tracked := newCheckpoints()
	first, second := tracked.track("bluesky"), tracked.track("bluesky")
	firstAcknowledged := tracked.seal("bluesky")
	third := tracked.track("bluesky")
	secondAcknowledged := tracked.seal("bluesky")
	tracked.settle("bluesky", third, nil)
	requirePending(t, firstAcknowledged, secondAcknowledged)
	tracked.settle("bluesky", second, nil)
	requirePending(t, firstAcknowledged, secondAcknowledged)
	tracked.settle("bluesky", first, errBroker)
	if err := <-firstAcknowledged; !errors.Is(err, errBroker) {
		t.Fatalf("first epoch error = %v", err)
	}
	if err := <-secondAcknowledged; err != nil {
		t.Fatalf("second epoch error = %v", err)
	}
	if err := <-tracked.seal("bluesky"); err != nil {
		t.Fatalf("empty epoch error = %v", err)
	}
}

func requirePending(t *testing.T, channels ...<-chan error) {
	t.Helper()
	for position, acknowledged := range channels {
		select {
		case err := <-acknowledged:
			t.Fatalf("epoch %d acknowledged early with %v", position, err)
		default:
		}
	}
}

func TestProducer_WrapsBrokerErrors(t *testing.T) {
	producer, client := newRecordingProducer()
	client.err = errBroker
	err := NewMatchedPublisher(producer, NewTopicNames("")).PublishMatched(context.Background(), []matching.MatchedSignal{exampleMatched()})
	var unavailable *resilience.UnavailableError
	if !errors.Is(err, errBroker) || errors.As(err, &unavailable) {
		t.Fatalf("error = %v", err)
	}
	client.err = timeoutError{}
	err = NewMatchedPublisher(producer, NewTopicNames("")).PublishMatched(context.Background(), []matching.MatchedSignal{exampleMatched()})
	if !errors.As(err, &unavailable) || unavailable.Dependency != "kafka" {
		t.Fatalf("error = %v", err)
	}
}

func TestWrapError_Unavailable(t *testing.T) {
	cases := []error{context.DeadlineExceeded, kgo.ErrClientClosed, kgo.ErrMaxBuffered, timeoutError{}}
	for _, cause := range cases {
		var unavailable *resilience.UnavailableError
		if err := wrapError("producing", cause); !errors.As(err, &unavailable) || !errors.Is(err, cause) {
			t.Fatalf("cause %v: error = %v", cause, err)
		}
	}
	if wrapError("producing", nil) != nil {
		t.Fatal("nil error was wrapped")
	}
}

func TestEventPublisher_BuildRecord(t *testing.T) {
	topics := NewTopicNames("")
	publisher := &EventPublisher{topics: topics}
	watch := outbox.OutboxEvent{
		ID: 7, Topic: topics.Watches, Key: "tenant-1:watch-1",
		Watch: outbox.WatchEvent{TenantID: "tenant-1", WatchID: "watch-1", Name: "go", Query: "golang", Sources: []string{"hackernews"}, IsEnabled: true, ChangedAt: publishedAt},
	}
	record, err := publisher.buildRecord(watch)
	decoded := &eventsv1.WatchChange{}
	if err != nil || decodeMessage(record, decoded) != nil {
		t.Fatalf("error = %v", err)
	}
	requireMessage(t, decoded, &eventsv1.WatchChange{
		Version: 1, TenantId: "tenant-1", WatchId: "watch-1", Name: "go", Query: "golang", Sources: []string{"hackernews"}, IsEnabled: true,
		ChangedAt: timestamppb.New(publishedAt),
	})
	if id, _ := readHeader(record, outboxIDHeader); id != "7" || string(record.Key) != "tenant-1:watch-1" {
		t.Fatalf("outbox id %q key %q", id, record.Key)
	}
}

func TestEventPublisher_BuildRecord_Rule(t *testing.T) {
	topics := NewTopicNames("")
	rule := outbox.RuleEvent{
		TenantID: "tenant-1", RuleID: "rule-1", WatchID: "watch-1", Kind: "match", Destination: "https://hooks.example.com",
		Filters: outbox.RuleFilters{IsJobPostingOnly: true, Sentiment: "negative", Topic: "go"}, IsEnabled: true,
		SecretCiphertext: []byte{0x01, 0x02}, ChangedAt: publishedAt,
	}
	record, err := (&EventPublisher{topics: topics}).buildRecord(outbox.OutboxEvent{ID: 8, Topic: topics.AlertRules, Rule: rule})
	decoded := &eventsv1.RuleChange{}
	if err != nil || decodeMessage(record, decoded) != nil {
		t.Fatalf("error = %v", err)
	}
	if contentType, _ := readHeader(record, contentTypeHeader); contentType != protobufContentType {
		t.Fatalf("content type = %q", contentType)
	}
	requireMessage(t, decoded, &eventsv1.RuleChange{
		Version: 1, TenantId: "tenant-1", RuleId: "rule-1", WatchId: "watch-1", Kind: "match", Destination: "https://hooks.example.com",
		IsEnabled: true, SecretCiphertext: []byte{0x01, 0x02}, ChangedAt: timestamppb.New(publishedAt),
		Filters: &eventsv1.RuleFilters{IsJobPostingOnly: true, Sentiment: "negative", Topic: "go"},
	})
}

func TestEventPublisher_BuildRecord_TombstoneAndInvalid(t *testing.T) {
	topics := NewTopicNames("")
	publisher := &EventPublisher{topics: topics}
	record, err := publisher.buildRecord(outbox.OutboxEvent{ID: 9, Topic: topics.Watches, Key: "tenant-1:watch-1", IsTombstone: true})
	if err != nil || record.Value != nil {
		t.Fatalf("error = %v, value = %q", err, record.Value)
	}
	invalid := outbox.OutboxEvent{ID: 10, Topic: topics.Watches, Watch: outbox.WatchEvent{Name: "\xff"}}
	if _, err := publisher.buildRecord(invalid); err == nil || !strings.Contains(err.Error(), "encoding outbox event 10") {
		t.Fatalf("error = %v", err)
	}
	if err := publisher.PublishEvents(context.Background(), []outbox.OutboxEvent{invalid}); err == nil {
		t.Fatal("invalid event was published")
	}
}

func TestDecodeDeadLetter(t *testing.T) {
	value, _ := encodeMessage(exampleMatchedMessage)
	record := &kgo.Record{Value: value, Timestamp: matchedAt, Headers: []kgo.RecordHeader{
		protobufHeader, {Key: errorHeader, Value: []byte("timeout")}, {Key: attemptsHeader, Value: []byte("3")}, {Key: "traceparent", Value: []byte("x")},
	}}
	letter, err := decodeDeadLetter(record)
	if err != nil || letter.Reason != "timeout" || letter.Attempts != 3 || !letter.DeadLetteredAt.Equal(matchedAt) {
		t.Fatalf("letter = %+v, error = %v", letter, err)
	}
	if letter.Record.Signal.Fingerprint != "9f2c1a" || len(letter.Record.Matches) != 1 || letter.Record.Version != 1 {
		t.Fatalf("record = %+v", letter.Record)
	}
	if _, err := decodeDeadLetter(&kgo.Record{Value: []byte("{"), Offset: 4}); err == nil || !strings.Contains(err.Error(), "offset 4") {
		t.Fatalf("error = %v", err)
	}
}

func TestDecodeDeadLetter_RefusesAnUnreadableAttemptsHeader(t *testing.T) {
	value, _ := encodeMessage(exampleMatchedMessage)
	record := &kgo.Record{Value: value, Headers: []kgo.RecordHeader{protobufHeader, {Key: attemptsHeader, Value: []byte("three")}}}
	if _, err := decodeDeadLetter(record); !errors.Is(err, strconv.ErrSyntax) || !strings.Contains(err.Error(), "attempts header") {
		t.Fatalf("error = %v", err)
	}
}

func TestDecodeDeadLetter_IgnoresUnknownFields(t *testing.T) {
	letter, err := decodeDeadLetter(&kgo.Record{Value: []byte(`{"version":1,"added_later":true}`)})
	if err != nil || letter.Record.Version != 1 {
		t.Fatalf("letter = %+v, error = %v", letter, err)
	}
}

func TestBuildPartitionRange(t *testing.T) {
	starts := kadm.ListedOffsets{"dlq": {0: {Topic: "dlq", Partition: 0, Offset: 2}, 1: {Topic: "dlq", Partition: 1, Offset: 5}}}
	ends := kadm.ListedOffsets{"dlq": {0: {Topic: "dlq", Partition: 0, Offset: 4}, 1: {Topic: "dlq", Partition: 1, Offset: 5}}}
	bounds, err := buildPartitionRange(starts, ends)
	if err != nil || len(bounds.starts) != 1 || bounds.ends[0] != 4 {
		t.Fatalf("bounds = %+v, error = %v", bounds, err)
	}
	ends["dlq"][0] = kadm.ListedOffset{Topic: "dlq", Partition: 0, Err: errBroker}
	if _, err := buildPartitionRange(starts, ends); !errors.Is(err, errBroker) {
		t.Fatalf("error = %v", err)
	}
}

func TestReadRun_VisitRecord_Boundaries(t *testing.T) {
	visited := 0
	run := readRun{
		query:   deadletter.DeadLetterQuery{To: matchedAt},
		pending: map[int32]int64{0: 10, 1: 10},
		visit:   func(context.Context, deadletter.DeadLetter) error { visited++; return nil },
	}
	if err := run.visitRecord(context.Background(), &kgo.Record{Partition: 2}); err != nil {
		t.Fatalf("error = %v", err)
	}
	if err := run.visitRecord(context.Background(), &kgo.Record{Partition: 0, Timestamp: matchedAt.Add(time.Second)}); err != nil {
		t.Fatalf("error = %v", err)
	}
	if err := run.visitRecord(context.Background(), &kgo.Record{Partition: 1, Offset: 10}); err != nil {
		t.Fatalf("error = %v", err)
	}
	if visited != 0 || len(run.pending) != 0 {
		t.Fatalf("visited = %d, pending = %v", visited, run.pending)
	}
}

func TestReadRun_VisitFetches_Errors(t *testing.T) {
	run := readRun{pending: map[int32]int64{0: 1}}
	fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "dlq", Partitions: []kgo.FetchPartition{{Partition: 0, Err: errBroker}}}}}}
	if err := run.visitFetches(context.Background(), fetches); !errors.Is(err, errBroker) {
		t.Fatalf("error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := run.visitFetches(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	invalid := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "dlq", Partitions: []kgo.FetchPartition{{Records: []*kgo.Record{{Value: []byte("{")}}}}}}}}
	if err := run.visitFetches(context.Background(), invalid); err == nil {
		t.Fatal("invalid record was visited")
	}
}

func TestTopicSpec_BuildConfigs(t *testing.T) {
	compacted := TopicSpec{Name: "watches", Partitions: 3, IsCompacted: true, MinimumInsyncReplicas: 2}.buildConfigs()
	if *compacted["cleanup.policy"] != "compact" || *compacted["retention.ms"] != "-1" || *compacted["min.insync.replicas"] != "2" {
		t.Fatalf("configs = %v", compacted)
	}
	deleted := TopicSpec{Name: "raw", Partitions: 12, Retention: 72 * time.Hour, MinimumInsyncReplicas: 1}.buildConfigs()
	if *deleted["cleanup.policy"] != "delete" || *deleted["retention.ms"] != "259200000" {
		t.Fatalf("configs = %v", deleted)
	}
}

func TestTopicNames_BuildTopicSpecs(t *testing.T) {
	specs := NewTopicNames("run1.").BuildTopicSpecs(2)
	if len(specs) != 9 || specs[0].Name != "run1.signals.raw" || specs[0].Partitions != 12 || !specs[4].IsCompacted || specs[7].MinimumInsyncReplicas != 2 {
		t.Fatalf("specs = %+v", specs)
	}
}

func TestTopicNames_BuildACLGrants_LeastPrivilege(t *testing.T) {
	topics := NewTopicNames("run1.")
	grants := topics.BuildACLGrants()
	has := func(principal string, resource ResourceKind, name string, operation kadm.ACLOperation) bool {
		for _, grant := range grants {
			if grant.Principal == principal && grant.Resource == resource && grant.Name == name && grant.Operation == operation {
				return true
			}
		}
		return false
	}
	expected := []bool{
		has("User:radar_ingest", TopicResource, topics.Raw, kadm.OpWrite),
		has("User:radar_ingest", ClusterResource, "kafka-cluster", kadm.OpIdempotentWrite),
		has("User:radar_enrich", TopicResource, topics.Matched, kadm.OpWrite),
		has("User:radar_api", TransactionalResource, "run1.radar-api-outbox", kadm.OpWrite),
		has("User:radar_keda", GroupResource, "run1.radar-enrich", kadm.OpDescribe),
		has("User:radar_match", GroupResource, "run1.radar-match", kadm.OpRead),
		has("User:radar_match", TopicResource, topics.Targets, kadm.OpWrite),
		has("User:radar_match", TopicResource, topics.Targets, kadm.OpRead),
		has("User:radar_ingest", TopicResource, topics.Targets, kadm.OpRead),
		has("User:radar_ingest", TopicResource, topics.Targets, kadm.OpWrite),
		has("User:radar_api", TopicResource, topics.Targets, kadm.OpWrite),
		has("User:radar_api", TopicResource, topics.Targets, kadm.OpRead),
	}
	for index, isPresent := range expected {
		if !isPresent {
			t.Fatalf("grant %d missing", index)
		}
	}
	if has("User:radar_ingest", TopicResource, topics.Enriched, kadm.OpWrite) || has("User:radar_index", ClusterResource, "kafka-cluster", kadm.OpIdempotentWrite) ||
		has("User:radar_alert", TopicResource, topics.Targets, kadm.OpRead) {
		t.Fatal("grant beyond least privilege")
	}
}

func TestACLGrant_BuildACL(t *testing.T) {
	for _, kind := range []ResourceKind{TopicResource, GroupResource, TransactionalResource, ClusterResource} {
		for _, isPrefixed := range []bool{false, true} {
			builder := ACLGrant{Principal: "User:radar_api", Resource: kind, Name: "x", IsPrefixed: isPrefixed, Operation: kadm.OpRead}.buildACL()
			if err := builder.ValidateCreate(); err != nil {
				t.Fatalf("kind %d prefixed %v: %v", kind, isPrefixed, err)
			}
		}
	}
}

func TestFindConfigError(t *testing.T) {
	if err := findConfigError(kadm.AlterConfigsResponses{{Name: "a"}, {Name: "b", Err: errBroker}}); !errors.Is(err, errBroker) {
		t.Fatalf("error = %v", err)
	}
	if err := findConfigError(nil); err != nil {
		t.Fatalf("error = %v", err)
	}
}

type fakeAdmin struct {
	createError    error
	partitionError error
	configError    error
	aclError       error
	aclResultError error
	partitionSets  int
}

func (a *fakeAdmin) CreateTopic(context.Context, int32, int16, map[string]*string, string) (kadm.CreateTopicResponse, error) {
	return kadm.CreateTopicResponse{Err: a.createError}, nil
}

func (a *fakeAdmin) UpdatePartitions(_ context.Context, _ int, topics ...string) (kadm.CreatePartitionsResponses, error) {
	a.partitionSets++
	return kadm.CreatePartitionsResponses{topics[0]: {Topic: topics[0], Err: a.partitionError}}, nil
}

func (a *fakeAdmin) AlterTopicConfigs(_ context.Context, _ []kadm.AlterConfig, topics ...string) (kadm.AlterConfigsResponses, error) {
	return kadm.AlterConfigsResponses{{Name: topics[0], Err: a.configError}}, nil
}

func (a *fakeAdmin) CreateACLs(context.Context, *kadm.ACLBuilder) (kadm.CreateACLsResults, error) {
	return kadm.CreateACLsResults{{Err: a.aclResultError}}, a.aclError
}

type fakeRequester struct {
	partitions int
	err        error
}

func (r fakeRequester) Request(_ context.Context, request kmsg.Request) (kmsg.Response, error) {
	if r.err != nil {
		return nil, r.err
	}
	response := kmsg.NewPtrMetadataResponse()
	for _, requested := range request.(*kmsg.MetadataRequest).Topics {
		topic := kmsg.NewMetadataResponseTopic()
		topic.Topic = requested.Topic
		topic.Partitions = make([]kmsg.MetadataResponseTopicPartition, r.partitions)
		response.Topics = append(response.Topics, topic)
	}
	return response, nil
}

func newFakeProvisioner(admin *fakeAdmin, partitions int) *Provisioner {
	return &Provisioner{admin: admin, requester: fakeRequester{partitions: partitions}}
}

var existingTopic = TopicSpec{Name: "signals.raw", Partitions: 12, Retention: time.Hour, MinimumInsyncReplicas: 1}

func TestProvisioner_EnsureTopics_GrowsOnlyUp(t *testing.T) {
	admin := &fakeAdmin{createError: kerr.TopicAlreadyExists}
	if err := newFakeProvisioner(admin, 6).EnsureTopics(context.Background(), []TopicSpec{existingTopic}); err != nil || admin.partitionSets != 1 {
		t.Fatalf("error = %v, partition sets = %d", err, admin.partitionSets)
	}
	if err := newFakeProvisioner(admin, 24).EnsureTopics(context.Background(), []TopicSpec{existingTopic}); err != nil || admin.partitionSets != 1 {
		t.Fatalf("error = %v, partition sets = %d", err, admin.partitionSets)
	}
}

func TestProvisioner_EnsureTopics_Errors(t *testing.T) {
	cases := map[string]*Provisioner{
		"create":     newFakeProvisioner(&fakeAdmin{createError: errBroker}, 12),
		"partitions": newFakeProvisioner(&fakeAdmin{createError: kerr.TopicAlreadyExists, partitionError: errBroker}, 6),
		"configs":    newFakeProvisioner(&fakeAdmin{createError: kerr.TopicAlreadyExists, configError: errBroker}, 12),
		"metadata":   {admin: &fakeAdmin{createError: kerr.TopicAlreadyExists}, requester: fakeRequester{err: errBroker}},
		"await":      {admin: &fakeAdmin{}, requester: fakeRequester{err: errBroker}},
	}
	for name, provisioner := range cases {
		if err := provisioner.EnsureTopics(context.Background(), []TopicSpec{existingTopic}); !errors.Is(err, errBroker) {
			t.Fatalf("%s: error = %v", name, err)
		}
	}
}

func TestProvisioner_EnsureTopics_AwaitsCreatedTopics(t *testing.T) {
	if err := newFakeProvisioner(&fakeAdmin{}, 12).EnsureTopics(context.Background(), []TopicSpec{existingTopic}); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestProvisioner_EnsureACLs_Errors(t *testing.T) {
	grants := []ACLGrant{{Principal: "User:radar_ingest", Name: "signals.raw", Operation: kadm.OpWrite}}
	if err := newFakeProvisioner(&fakeAdmin{aclError: errBroker}, 0).EnsureACLs(context.Background(), grants); !errors.Is(err, errBroker) {
		t.Fatalf("error = %v", err)
	}
	if err := newFakeProvisioner(&fakeAdmin{aclResultError: errBroker}, 0).EnsureACLs(context.Background(), grants); !errors.Is(err, errBroker) {
		t.Fatalf("result error = %v", err)
	}
	provisioner := &Provisioner{admin: &fakeAdmin{createError: errBroker}, topics: []TopicSpec{existingTopic}, grants: grants}
	if err := provisioner.ProvisionTopics(context.Background()); !errors.Is(err, errBroker) {
		t.Fatalf("provision error = %v", err)
	}
}

func BenchmarkRawPublisher_PublishRaw(b *testing.B) {
	producer := &Producer{client: &discardingClient{}, propagator: tracing.NewPropagator()}
	observer := newPublishObserver()
	publisher := NewRawPublisher(producer, NewTopicNames(""), observer, observer)
	for b.Loop() {
		if err := publisher.PublishRaw(context.Background(), exampleRaw); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "signals/s")
}

type discardingClient struct{ recordingClient }

func (c *discardingClient) Produce(_ context.Context, record *kgo.Record, promise func(*kgo.Record, error)) {
	promise(record, nil)
}

func TestBuildClientOptions_RejectsAnUnknownCompression(t *testing.T) {
	settings := ConnectionSettings{Brokers: []string{"localhost:1"}, TLS: &tls.Config{}, MaximumBufferedRecords: testBufferedRecords, Compression: "brotli"}
	if _, err := BuildClientOptions(settings); !errors.Is(err, ErrUnknownCompression) {
		t.Fatalf("error = %v", err)
	}
	for codec := range compressionCodecs {
		settings.Compression = codec
		if _, err := BuildClientOptions(settings); err != nil {
			t.Fatalf("codec %s: %v", codec, err)
		}
	}
}

func TestDecodeMessage_ReadsProtobufAndLegacyJSONRecords(t *testing.T) {
	binary, err := encodeMessage(exampleMatchedMessage)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	legacy, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(exampleMatchedMessage)
	if err != nil {
		t.Fatalf("encode legacy: %v", err)
	}
	records := map[string]*kgo.Record{
		"protobuf":    {Value: binary, Headers: []kgo.RecordHeader{protobufHeader}},
		"legacy json": {Value: legacy},
	}
	for name, record := range records {
		decoded := &eventsv1.MatchedSignal{}
		if err := decodeMessage(record, decoded); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		requireMessage(t, decoded, exampleMatchedMessage)
	}
	if err := decodeMessage(&kgo.Record{Value: binary}, &eventsv1.MatchedSignal{}); err == nil {
		t.Fatal("binary record without content type decoded as json")
	}
}

func TestNewConnection_KeepsTheConfiguredLingerAndCompression(t *testing.T) {
	settings := ConnectionSettings{
		Brokers: []string{"localhost:1"}, TLS: &tls.Config{}, MaximumBufferedRecords: testBufferedRecords,
		ProducerLinger: 25 * time.Millisecond, Compression: "lz4",
	}
	connection, err := NewConnection(settings)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.client.Close()
	if linger := connection.client.OptValue(kgo.ProducerLinger); linger != settings.ProducerLinger {
		t.Fatalf("linger = %v", linger)
	}
	codecs, isList := connection.client.OptValue(kgo.ProducerBatchCompression).([]kgo.CompressionCodec)
	if !isList || len(codecs) != 1 || codecs[0] != kgo.Lz4Compression() {
		t.Fatalf("compression = %v", connection.client.OptValue(kgo.ProducerBatchCompression))
	}
}

func TestNewConnection_SplitsTheProducerBufferAcrossConnections(t *testing.T) {
	cases := []struct {
		name            string
		connections     int
		bufferedRecords int
		wantProducers   int
		wantRecords     int64
		wantBytes       int64
	}{
		{name: "unset counts as one connection", connections: 0, bufferedRecords: testBufferedRecords, wantProducers: 1, wantRecords: testBufferedRecords, wantBytes: maximumBufferedBytes},
		{name: "four connections share the budget", connections: 4, bufferedRecords: testBufferedRecords, wantProducers: 4, wantRecords: testBufferedRecords / 4, wantBytes: maximumBufferedBytes / 4},
		{name: "never below one record or one batch", connections: 128, bufferedRecords: 3, wantProducers: 128, wantRecords: 1, wantBytes: maximumBatchBytes},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			connection, err := NewConnection(ConnectionSettings{
				Brokers: []string{"localhost:1"}, TLS: &tls.Config{}, MaximumBufferedRecords: testCase.bufferedRecords,
				ProducerConnections: testCase.connections, Compression: "none",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer closeClients(connection.producers)
			if len(connection.producers) != testCase.wantProducers {
				t.Fatalf("producers = %d, want %d", len(connection.producers), testCase.wantProducers)
			}
			for _, producer := range connection.producers {
				if records := producer.OptValue(kgo.MaxBufferedRecords); records != testCase.wantRecords {
					t.Fatalf("buffered records = %v, want %d", records, testCase.wantRecords)
				}
				if bytes := producer.OptValue(kgo.MaxBufferedBytes); bytes != testCase.wantBytes {
					t.Fatalf("buffered bytes = %v, want %d", bytes, testCase.wantBytes)
				}
			}
		})
	}
}

func TestRawPublisher_WithSeveralConnections_KeepsEachKeyOnOneConnectionAndAcknowledgesThemAll(t *testing.T) {
	clients := []*recordingClient{{}, {}, {}, {}}
	spread := make([]recordProducer, 0, len(clients))
	for _, client := range clients {
		spread = append(spread, client)
	}
	producer := &Producer{client: clients[0], spread: spread, propagator: tracing.NewPropagator()}
	observer := newPublishObserver()
	publisher := NewRawPublisher(producer, NewTopicNames(""), observer, observer)
	for index := range 400 {
		raw := exampleRaw
		raw.ExternalID = strconv.Itoa(index % 100)
		if err := publisher.PublishRaw(context.Background(), raw); err != nil {
			t.Fatal(err)
		}
	}
	owners := map[string]int{}
	for position, client := range clients {
		if len(client.records) == 0 {
			t.Fatalf("connection %d received nothing", position)
		}
		for _, record := range client.records {
			if owner, isSeen := owners[string(record.Key)]; isSeen && owner != position {
				t.Fatalf("key %s went to connections %d and %d", record.Key, owner, position)
			}
			owners[string(record.Key)] = position
		}
	}
	if err := <-publisher.Checkpoint(exampleRaw.Source); err != nil || observer.ingested[exampleRaw.Source] != 400 {
		t.Fatalf("checkpoint error = %v, ingested = %d", err, observer.ingested[exampleRaw.Source])
	}
}
