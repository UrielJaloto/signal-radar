//go:build integration

package kafka

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
)

const testBroker = "localhost:19093"

var secretsFolder = filepath.Join("..", "..", "..", "env")

func readPassword(t *testing.T, user string) string {
	t.Helper()
	variable := "RADAR_KAFKA_" + strings.ToUpper(user) + "_PASSWORD"
	if password, isSet := os.LookupEnv(variable); isSet {
		return password
	}
	file, err := os.Open(filepath.Join(secretsFolder, ".env"))
	if err != nil {
		t.Fatalf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %v", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if value, isFound := strings.CutPrefix(scanner.Text(), variable+"="); isFound {
			return value
		}
	}
	t.Fatalf("env/.env has no %s", variable)
	return ""
}

func buildSettings(t *testing.T, user string) ConnectionSettings {
	t.Helper()
	config, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: filepath.Join(secretsFolder, "secrets", "tls", "kafka", "ca.crt")})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	return ConnectionSettings{Brokers: []string{testBroker}, ClientID: "radar-test", Username: user, Password: readPassword(t, user), TLS: config, MaximumBufferedRecords: testBufferedRecords, Compression: "snappy"}
}

func connect(t *testing.T, user string) *Connection {
	t.Helper()
	connection, err := NewConnection(buildSettings(t, user))
	if err != nil {
		t.Fatalf("connection: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := connection.Open(ctx); err != nil {
		t.Fatalf("kafka is down, run docker compose -f env/compose.yaml up -d --wait kafka: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	return connection
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func uniqueTopics(t *testing.T) TopicNames {
	t.Helper()
	random := make([]byte, 4)
	_, _ = rand.Read(random)
	return NewTopicNames("t" + hex.EncodeToString(random) + ".")
}

func provision(t *testing.T, admin *Connection, topics TopicNames, grants []ACLGrant) *Provisioner {
	t.Helper()
	specs := topics.BuildTopicSpecs(1)
	provisioner := NewProvisioner(admin, specs, grants)
	if err := provisioner.ProvisionTopics(testContext(t)); err != nil {
		t.Fatalf("provision: %v", err)
	}
	t.Cleanup(func() { removeProvisioned(admin, specs, grants) })
	return provisioner
}

func removeProvisioned(admin *Connection, specs []TopicSpec, grants []ACLGrant) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := kadm.NewClient(admin.client)
	for _, topic := range specs {
		_, _ = client.DeleteTopics(ctx, topic.Name)
	}
	for _, grant := range grants {
		_, _ = client.DeleteACLs(ctx, grant.buildACL())
	}
}

func consumeRecords(t *testing.T, topic string, count int, options ...kgo.Opt) []*kgo.Record {
	t.Helper()
	base, err := BuildClientOptions(buildSettings(t, "radar_admin"))
	if err != nil {
		t.Fatalf("options: %v", err)
	}
	base = append(base, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	consumer, err := kgo.NewClient(append(base, options...)...)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer consumer.Close()
	ctx := testContext(t)
	var records []*kgo.Record
	for len(records) < count {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of %d records from %s", len(records), count, topic)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

func installTracer(t *testing.T) {
	t.Helper()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
}

func TestProducer_RoundTrip(t *testing.T) {
	installTracer(t)
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	observer := newPublishObserver()
	publisher := NewRawPublisher(NewProducer(admin, tracing.NewPropagator()), topics, observer, observer)
	if err := publisher.PublishRaw(testContext(t), exampleRaw); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := <-publisher.Checkpoint(exampleRaw.Source); err != nil || observer.ingested[exampleRaw.Source] != 1 {
		t.Fatalf("await: %v, ingested = %v", err, observer.ingested)
	}
	record := consumeRecords(t, topics.Raw, 1)[0]
	decoded := exampleRawMessage.ProtoReflect().New().Interface()
	if err := decodeMessage(record, decoded); err != nil {
		t.Fatalf("decode: %v", err)
	}
	requireMessage(t, decoded, exampleRawMessage)
	if parent, isFound := readHeader(record, "traceparent"); !isFound || parent == "" || string(record.Key) != "hackernews:41234567" {
		t.Fatalf("key %q traceparent %q", record.Key, parent)
	}
}

func produceUntilAuthorized(ctx context.Context, client *kgo.Client, record *kgo.Record) error {
	for {
		err := client.ProduceSync(ctx, record).FirstErr()
		if err == nil || ctx.Err() != nil || !errors.Is(err, kerr.TopicAuthorizationFailed) {
			return err
		}
	}
}

func TestProvisioner_ACLs_LeastPrivilege(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, topics.BuildACLGrants())
	ingest := connect(t, "radar_ingest")
	ctx := testContext(t)
	if err := produceUntilAuthorized(ctx, ingest.client, &kgo.Record{Topic: topics.Raw, Value: []byte("{}")}); err != nil {
		t.Fatalf("produce to raw: %v", err)
	}
	err := ingest.client.ProduceSync(ctx, &kgo.Record{Topic: topics.Enriched, Value: []byte("{}")}).FirstErr()
	if !errors.Is(err, kerr.TopicAuthorizationFailed) {
		t.Fatalf("produce to enriched error = %v", err)
	}
	options, _ := BuildClientOptions(buildSettings(t, "radar_ingest"))
	reader, err := kgo.NewClient(append(options, kgo.ConsumeTopics(topics.Watches))...)
	if err != nil {
		t.Fatalf("reader: %v", err)
	}
	defer reader.Close()
	if fetchError := reader.PollFetches(ctx).Err0(); !errors.Is(fetchError, kerr.TopicAuthorizationFailed) {
		t.Fatalf("read watches error = %v", fetchError)
	}
}

func publishDeadLetters(t *testing.T, admin *Connection, topic string, moments []time.Time) {
	t.Helper()
	value, err := encodeMessage(exampleMatchedMessage)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	for _, moment := range moments {
		record := &kgo.Record{Topic: topic, Key: []byte("9f2c1a"), Value: value, Timestamp: moment, Headers: []kgo.RecordHeader{protobufHeader}}
		if err := admin.client.ProduceSync(testContext(t), record).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
}

func TestDeadLetterReader_ReadDeadLetters_Range(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	moments := []time.Time{publishedAt, publishedAt.Add(time.Minute), publishedAt.Add(2 * time.Minute), publishedAt.Add(3 * time.Minute), publishedAt.Add(4 * time.Minute)}
	publishDeadLetters(t, admin, topics.DeadLetter, moments)
	var visited []time.Time
	reader := NewDeadLetterReader(buildSettings(t, "radar_admin"), topics)
	query := deadletter.DeadLetterQuery{From: moments[1], To: moments[3]}
	err := reader.ReadDeadLetters(testContext(t), query, func(_ context.Context, letter deadletter.DeadLetter) error {
		visited = append(visited, letter.DeadLetteredAt)
		return nil
	})
	if err != nil || len(visited) != 3 {
		t.Fatalf("visited = %v, error = %v", visited, err)
	}
	for index, moment := range visited {
		if !moment.Equal(moments[index+1]) {
			t.Fatalf("visit %d at %v, want %v", index, moment, moments[index+1])
		}
	}
}

func TestDeadLetterReader_ReadDeadLetters_UntilEnd(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	publishDeadLetters(t, admin, topics.DeadLetter, []time.Time{publishedAt, publishedAt.Add(time.Minute)})
	count := 0
	err := NewDeadLetterReader(buildSettings(t, "radar_admin"), topics).ReadDeadLetters(testContext(t), deadletter.DeadLetterQuery{},
		func(context.Context, deadletter.DeadLetter) error { count++; return nil })
	if err != nil || count != 2 {
		t.Fatalf("count = %d, error = %v", count, err)
	}
}

func TestDeadLetterReader_ReadDeadLetters_Empty(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	err := NewDeadLetterReader(buildSettings(t, "radar_admin"), topics).ReadDeadLetters(testContext(t), deadletter.DeadLetterQuery{},
		func(context.Context, deadletter.DeadLetter) error { t.Fatal("visited an empty topic"); return nil })
	if err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestDeadLetterReader_ReadDeadLetters_StopsOnVisitError(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	publishDeadLetters(t, admin, topics.DeadLetter, []time.Time{publishedAt})
	err := NewDeadLetterReader(buildSettings(t, "radar_admin"), topics).ReadDeadLetters(testContext(t), deadletter.DeadLetterQuery{},
		func(context.Context, deadletter.DeadLetter) error { return errBroker })
	if !errors.Is(err, errBroker) {
		t.Fatalf("error = %v", err)
	}
}

func TestDeadLetterReader_ReadDeadLetters_Unavailable(t *testing.T) {
	settings := buildSettings(t, "radar_admin")
	settings.Brokers = []string{"localhost:1"}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := NewDeadLetterReader(settings, NewTopicNames("")).ReadDeadLetters(ctx, deadletter.DeadLetterQuery{}, nil)
	var unavailable *resilience.UnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("error = %v", err)
	}
}

func newEventPublisher(t *testing.T, topics TopicNames) *EventPublisher {
	t.Helper()
	publisher, err := NewEventPublisher(buildSettings(t, "radar_admin"), topics, tracing.NewPropagator())
	if err != nil {
		t.Fatalf("event publisher: %v", err)
	}
	t.Cleanup(func() { _ = publisher.Close(context.Background()) })
	return publisher
}

func watchEvent(topics TopicNames, id int64, watchID string) outbox.OutboxEvent {
	return outbox.OutboxEvent{
		ID: id, Topic: topics.Watches, Key: "tenant-1:" + watchID,
		Watch: outbox.WatchEvent{TenantID: "tenant-1", WatchID: watchID, Name: watchID, Query: "golang", IsEnabled: true, ChangedAt: publishedAt},
	}
}

func TestEventPublisher_FencesStaleProducer(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	stale, current := newEventPublisher(t, topics), newEventPublisher(t, topics)
	ctx := testContext(t)
	if err := stale.PublishEvents(ctx, []outbox.OutboxEvent{watchEvent(topics, 1, "first")}); err != nil {
		t.Fatalf("stale first publish: %v", err)
	}
	if err := current.PublishEvents(ctx, []outbox.OutboxEvent{watchEvent(topics, 2, "second")}); err != nil {
		t.Fatalf("current publish: %v", err)
	}
	if err := stale.PublishEvents(ctx, []outbox.OutboxEvent{watchEvent(topics, 3, "fenced")}); err == nil {
		t.Fatal("stale producer was not fenced")
	}
	if err := current.PublishEvents(ctx, []outbox.OutboxEvent{watchEvent(topics, 4, "third")}); err != nil {
		t.Fatalf("current second publish: %v", err)
	}
	records := consumeRecords(t, topics.Watches, 3, kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	for _, record := range records {
		if strings.HasSuffix(string(record.Key), "fenced") {
			t.Fatalf("read_committed reader saw the fenced record")
		}
	}
}

func TestEventPublisher_Tombstone(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	event := outbox.OutboxEvent{ID: 11, Topic: topics.Watches, Key: "tenant-1:watch-1", IsTombstone: true}
	if err := newEventPublisher(t, topics).PublishEvents(testContext(t), []outbox.OutboxEvent{event}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	record := consumeRecords(t, topics.Watches, 1, kgo.FetchIsolationLevel(kgo.ReadCommitted()))[0]
	if id, _ := readHeader(record, outboxIDHeader); record.Value != nil || id != "11" {
		t.Fatalf("value %q outbox id %q", record.Value, id)
	}
}

func TestEventPublisher_AbortsOnProduceError(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	publisher := newEventPublisher(t, topics)
	ctx, cancel := context.WithCancel(testContext(t))
	cancel()
	if err := publisher.PublishEvents(ctx, []outbox.OutboxEvent{watchEvent(topics, 5, "aborted")}); err == nil {
		t.Fatal("canceled publish succeeded")
	}
	if err := publisher.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := publisher.PublishEvents(testContext(t), []outbox.OutboxEvent{watchEvent(topics, 6, "closed")}); err == nil {
		t.Fatal("closed publisher began a transaction")
	}
}

func TestDeadLetterPublisher_Headers(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provision(t, admin, topics, nil)
	letter := enrichment.DeadLetter{Record: enrichment.MatchedSignal{Version: 1, Signal: enrichment.RawSignal(exampleRaw), MatchedAt: matchedAt}, Reason: "poison", Attempts: 5}
	if err := NewDeadLetterPublisher(NewProducer(admin, tracing.NewPropagator()), topics).PublishDeadLetter(testContext(t), letter); err != nil {
		t.Fatalf("publish: %v", err)
	}
	record := consumeRecords(t, topics.DeadLetter, 1)[0]
	reason, _ := readHeader(record, errorHeader)
	attempts, _ := readHeader(record, attemptsHeader)
	if reason != "poison" || attempts != "5" {
		t.Fatalf("reason %q attempts %q", reason, attempts)
	}
}

func describeTopic(t *testing.T, admin *Connection, name string) (int, string) {
	t.Helper()
	client := kadm.NewClient(admin.client)
	details, err := client.ListTopics(testContext(t), name)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	configs, err := client.DescribeTopicConfigs(testContext(t), name)
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	config, _ := configs.On(name, nil)
	for _, entry := range config.Configs {
		if entry.Key == "cleanup.policy" {
			return len(details[name].Partitions), entry.MaybeValue()
		}
	}
	return len(details[name].Partitions), ""
}

func TestProvisioner_EnsureTopics_Idempotent(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provisioner := provision(t, admin, topics, nil)
	specs := topics.BuildTopicSpecs(1)
	if err := provisioner.EnsureTopics(testContext(t), specs); err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if partitions, policy := describeTopic(t, admin, topics.Raw); partitions != 12 || policy != "delete" {
		t.Fatalf("raw partitions %d policy %q", partitions, policy)
	}
	if partitions, policy := describeTopic(t, admin, topics.Watches); partitions != 3 || policy != "compact" {
		t.Fatalf("watches partitions %d policy %q", partitions, policy)
	}
}

func TestProvisioner_EnsureTopics_AddsPartitions(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provisioner := provision(t, admin, topics, nil)
	grown := TopicSpec{Name: topics.Spikes, Partitions: 6, Retention: time.Hour, MinimumInsyncReplicas: 1}
	if err := provisioner.EnsureTopics(testContext(t), []TopicSpec{grown}); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	shrunk := grown
	shrunk.Partitions = 3
	if err := provisioner.EnsureTopics(testContext(t), []TopicSpec{shrunk}); err != nil {
		t.Fatalf("ensure with fewer partitions: %v", err)
	}
	if partitions := awaitPartitions(t, admin, topics.Spikes, 6); partitions != 6 {
		t.Fatalf("partitions = %d, want 6", partitions)
	}
}

func awaitPartitions(t *testing.T, admin *Connection, name string, want int) int {
	t.Helper()
	deadline := clock.NewClock().After(10 * time.Second)
	for {
		partitions, _ := describeTopic(t, admin, name)
		if partitions == want {
			return partitions
		}
		select {
		case <-deadline:
			return partitions
		case <-clock.NewClock().After(200 * time.Millisecond):
		}
	}
}

func TestProvisioner_ProvisionTopics_Idempotent(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	grants := topics.BuildACLGrants()
	provisioner := provision(t, admin, topics, grants)
	if err := provisioner.ProvisionTopics(testContext(t)); err != nil {
		t.Fatalf("second provision: %v", err)
	}
	described, err := kadm.NewClient(admin.client).DescribeACLs(testContext(t), grants[0].buildACL())
	if err != nil || len(described) == 0 || len(described[0].Described) == 0 {
		t.Fatalf("described = %+v, error = %v", described, err)
	}
}

func TestProvisioner_RefusedWithoutPrivileges(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	grants := topics.BuildACLGrants()
	provision(t, admin, topics, grants)
	denied := NewProvisioner(connect(t, "radar_match"), nil, nil)
	ctx := testContext(t)
	if err := denied.EnsureTopics(ctx, []TopicSpec{{Name: topics.PrefixName("unknown"), Partitions: 1, Retention: time.Hour, MinimumInsyncReplicas: 1}}); err == nil {
		t.Fatal("topic created without privileges")
	}
	if err := denied.EnsureACLs(ctx, grants[:1]); err == nil {
		t.Fatal("acl created without privileges")
	}
}

func TestProvisioner_RejectsInvalidConfig(t *testing.T) {
	admin := connect(t, "radar_admin")
	topics := uniqueTopics(t)
	provisioner := provision(t, admin, topics, nil)
	invalid := TopicSpec{Name: topics.Spikes, Partitions: 3, Retention: time.Hour, MinimumInsyncReplicas: 0}
	if err := provisioner.EnsureTopics(testContext(t), []TopicSpec{invalid}); err == nil {
		t.Fatal("invalid min.insync.replicas accepted")
	}
}

func TestProvisioner_Unavailable(t *testing.T) {
	admin := connect(t, "radar_admin")
	closed, err := NewConnection(buildSettings(t, "radar_admin"))
	if err != nil {
		t.Fatalf("connection: %v", err)
	}
	_ = closed.Close(context.Background())
	provisioner := NewProvisioner(closed, uniqueTopics(t).BuildTopicSpecs(1), nil)
	var unavailable *resilience.UnavailableError
	if err := provisioner.ProvisionTopics(testContext(t)); !errors.As(err, &unavailable) {
		t.Fatalf("error = %v", err)
	}
	if err := provisioner.EnsureACLs(testContext(t), uniqueTopics(t).BuildACLGrants()[:1]); !errors.As(err, &unavailable) {
		t.Fatalf("acl error = %v", err)
	}
	if err := admin.Open(testContext(t)); err != nil {
		t.Fatalf("open: %v", err)
	}
}
