//go:build integration

package consumer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/UrielJaloto/signal-radar/internal/services/live"
)

const (
	testBroker = "localhost:19093"
	adminUser  = "radar_admin"
)

var secretsFolder = filepath.Join("..", "..", "..", "env")

type contextClock struct{}

func (contextClock) After(duration time.Duration) <-chan time.Time {
	fired := make(chan time.Time, 1)
	go func() {
		wait, cancel := context.WithTimeout(context.Background(), duration)
		defer cancel()
		<-wait.Done()
		fired <- time.Time{}
	}()
	return fired
}

func (contextClock) NewTicker(time.Duration) (<-chan time.Time, func()) {
	ticks := make(chan time.Time, 1)
	ticks <- time.Time{}
	return ticks, func() {}
}

type collectingHandler struct {
	mutex   sync.Mutex
	seen    []Record
	respond func(records []Record) (BatchResult, error)
	revoked [][]int32
}

func (h *collectingHandler) HandleBatch(_ context.Context, records []Record) (BatchResult, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if records == nil {
		return BatchResult{}, nil
	}
	result, err := h.respond(records)
	if err == nil {
		h.seen = append(h.seen, records...)
	}
	return result, err
}

func (h *collectingHandler) RevokePartitions(partitions []int32) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.revoked = append(h.revoked, partitions)
}

func (h *collectingHandler) values() []string {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	values := make([]string, 0, len(h.seen))
	for _, record := range h.seen {
		values = append(values, string(record.Value))
	}
	return values
}

func (h *collectingHandler) revocations() int {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return len(h.revoked)
}

func readPassword(t *testing.T) string {
	t.Helper()
	variable := "RADAR_KAFKA_" + strings.ToUpper(adminUser) + "_PASSWORD"
	if password, isSet := os.LookupEnv(variable); isSet {
		return password
	}
	file, err := os.Open(filepath.Join(secretsFolder, ".env"))
	if err != nil {
		t.Fatalf("compose secrets missing: %v", err)
	}
	defer file.Close()
	for scanner := bufio.NewScanner(file); scanner.Scan(); {
		if value, isFound := strings.CutPrefix(scanner.Text(), variable+"="); isFound {
			return value
		}
	}
	t.Fatalf("env/.env has no %s", variable)
	return ""
}

func clientSettings(t *testing.T) ClientSettings {
	t.Helper()
	authority, err := os.ReadFile(filepath.Join(secretsFolder, "secrets", "tls", "kafka", "ca.crt"))
	if err != nil {
		t.Fatalf("kafka ca: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(authority)
	return ClientSettings{Brokers: []string{testBroker}, ClientID: "radar-consumer-test", Username: adminUser, Password: readPassword(t), TLS: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}}
}

func adminClient(t *testing.T) (*kgo.Client, *kadm.Client) {
	t.Helper()
	options, err := buildClientOptions(clientSettings(t))
	if err != nil {
		t.Fatalf("options: %v", err)
	}
	client, err := kgo.NewClient(append(options, kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(client.Close)
	return client, kadm.NewClient(client)
}

func uniqueName(prefix string) string {
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	return prefix + "-" + hex.EncodeToString(suffix)
}

func createTopic(t *testing.T, partitions int32, isCompacted bool) string {
	t.Helper()
	_, admin := adminClient(t)
	topic := uniqueName("test.consumer")
	configs := map[string]*string{}
	if isCompacted {
		policy := "compact"
		configs["cleanup.policy"] = &policy
	}
	ctx := testContext(t)
	if _, err := admin.CreateTopic(ctx, partitions, 1, configs, topic); err != nil {
		t.Fatalf("kafka is down, run docker compose -f env/compose.yaml up -d --wait kafka: %v", err)
	}
	t.Cleanup(func() { _, _ = admin.DeleteTopics(context.Background(), topic) })
	waitFor(t, func() bool { return hasLeaders(ctx, admin, topic, partitions) })
	return topic
}

func hasLeaders(ctx context.Context, admin *kadm.Client, topic string, partitions int32) bool {
	details, err := admin.ListTopics(ctx, topic)
	if err != nil || details[topic].Err != nil || int32(len(details[topic].Partitions)) != partitions {
		return false
	}
	for _, partition := range details[topic].Partitions {
		if partition.Leader < 0 || partition.Err != nil {
			return false
		}
	}
	return true
}

func produce(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	client, _ := adminClient(t)
	if err := client.ProduceSync(testContext(t), records...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	for !condition() {
		if deadline.Err() != nil {
			t.Fatal("condition not reached")
		}
		runtime.Gosched()
	}
}

func idle(duration time.Duration) {
	pause, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	<-pause.Done()
}

func startReader(t *testing.T, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = run(ctx)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return sync.OnceFunc(stop)
}

func newTestReader(t *testing.T, topic, group string, handler BatchHandler, gate Gate) (*GroupReader, *fakeSkips) {
	t.Helper()
	skips := &fakeSkips{}
	settings := GroupSettings{Client: clientSettings(t), Group: group, Topic: topic, Gate: gate, Backoff: func(int) time.Duration { return 50 * time.Millisecond }}
	observers := ReaderObservers{Tracer: passTracer{}, Lag: &syncLag{}, Skips: skips, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
	return NewGroupReader(settings, handler, observers, contextClock{}), skips
}

type syncLag struct{ mutex sync.Mutex }

func (l *syncLag) RecordLag(string, int32, int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
}

func valueRecord(topic string, partition int32, value string) *kgo.Record {
	return &kgo.Record{Topic: topic, Partition: partition, Value: []byte(value)}
}

func commitEverything(records []Record) (BatchResult, error) {
	return commitEveryOffset(records), nil
}

func TestGroupReader_CommitsAfterSuccess(t *testing.T) {
	topic, group := createTopic(t, 1, false), uniqueName("group")
	produce(t, valueRecord(topic, 0, "a"), valueRecord(topic, 0, "b"), valueRecord(topic, 0, "c"))
	first := &collectingHandler{respond: commitEverything}
	reader, _ := newTestReader(t, topic, group, first, nil)
	stop := startReader(t, reader.Run)
	waitFor(t, func() bool { return len(first.values()) == 3 })
	stop()
	produce(t, valueRecord(topic, 0, "d"))
	second := &collectingHandler{respond: commitEverything}
	restarted, _ := newTestReader(t, topic, group, second, nil)
	startReader(t, restarted.Run)
	waitFor(t, func() bool { return len(second.values()) >= 1 })
	if values := second.values(); len(values) != 1 || values[0] != "d" {
		t.Fatalf("redelivered = %v", values)
	}
}

func TestGroupReader_RedeliversAfterFailure(t *testing.T) {
	topic, group := createTopic(t, 1, false), uniqueName("group")
	produce(t, valueRecord(topic, 0, "a"), valueRecord(topic, 0, "b"))
	failing := &collectingHandler{respond: func([]Record) (BatchResult, error) { return BatchResult{}, nil }}
	reader, _ := newTestReader(t, topic, group, failing, nil)
	stop := startReader(t, reader.Run)
	waitFor(t, func() bool { return len(failing.values()) >= 2 })
	stop()
	again := &collectingHandler{respond: commitEverything}
	restarted, _ := newTestReader(t, topic, group, again, nil)
	startReader(t, restarted.Run)
	waitFor(t, func() bool { return len(again.values()) == 2 })
	if values := again.values(); !slices.Equal(values, []string{"a", "b"}) {
		t.Fatalf("redelivered = %v", values)
	}
}

func TestGroupReader_PausesAndResumes(t *testing.T) {
	topic := createTopic(t, 1, false)
	produce(t, valueRecord(topic, 0, "a"), valueRecord(topic, 0, "b"))
	var pauses int
	handler := &collectingHandler{}
	handler.respond = func(records []Record) (BatchResult, error) {
		if pauses < 2 {
			pauses++
			return BatchResult{PausedPartitions: []int32{0}}, nil
		}
		return commitEveryOffset(records), nil
	}
	reader, skips := newTestReader(t, topic, uniqueName("group"), handler, nil)
	startReader(t, reader.Run)
	waitFor(t, func() bool { return len(handler.values()) == 2 })
	if values := handler.values(); !slices.Equal(values, []string{"a", "b"}) || skips.count() != 0 {
		t.Fatalf("values %v skips %d", values, skips.count())
	}
}

func TestGroupReader_PausesOnlyFailedPartition(t *testing.T) {
	topic, group := createTopic(t, 2, false), uniqueName("group")
	produce(t, valueRecord(topic, 0, "stuck"), valueRecord(topic, 1, "first"))
	handler := &collectingHandler{respond: func(records []Record) (BatchResult, error) {
		if slices.ContainsFunc(records, func(record Record) bool { return record.Partition == 0 }) {
			return BatchResult{PausedPartitions: []int32{0}}, nil
		}
		return commitEveryOffset(records), nil
	}}
	reader, _ := newTestReader(t, topic, group, handler, nil)
	startReader(t, reader.Run)
	waitFor(t, func() bool { return slices.Contains(handler.values(), "first") })
	produce(t, valueRecord(topic, 1, "second"))
	waitFor(t, func() bool { return slices.Contains(handler.values(), "second") })
	_, admin := adminClient(t)
	waitFor(t, func() bool {
		committed, err := admin.FetchOffsets(testContext(t), group)
		one, hasOne := committed.Lookup(topic, 1)
		_, hasZero := committed.Lookup(topic, 0)
		return err == nil && hasOne && one.At == 2 && !hasZero
	})
}

func TestGroupReader_SkipsPoisonRecord(t *testing.T) {
	topic := createTopic(t, 1, false)
	produce(t, valueRecord(topic, 0, "good"), valueRecord(topic, 0, "poison"), valueRecord(topic, 0, "after"))
	handler := &collectingHandler{respond: func(records []Record) (BatchResult, error) {
		if slices.ContainsFunc(records, func(record Record) bool { return string(record.Value) == "poison" }) {
			return BatchResult{}, errPlain
		}
		return commitEveryOffset(records), nil
	}}
	reader, skips := newTestReader(t, topic, uniqueName("group"), handler, nil)
	startReader(t, reader.Run)
	waitFor(t, func() bool { return slices.Contains(handler.values(), "after") })
	produce(t, valueRecord(topic, 0, "later"))
	waitFor(t, func() bool { return slices.Contains(handler.values(), "later") })
	if skips.count() != 1 || slices.Contains(handler.values(), "poison") {
		t.Fatalf("skips %d values %v", skips.count(), handler.values())
	}
}

type channelGate struct{ open chan struct{} }

func (g channelGate) WaitUntilCaughtUp(ctx context.Context) error {
	select {
	case <-g.open:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestGroupReader_WaitsForGate(t *testing.T) {
	topic, changes := createTopic(t, 1, false), createTopic(t, 1, true)
	produce(t, valueRecord(topic, 0, "a"))
	state := NewStateReader(StateSettings{Client: clientSettings(t), Topic: changes}, func(context.Context, []Record) {})
	handler := &collectingHandler{respond: commitEverything}
	reader, _ := newTestReader(t, topic, uniqueName("group"), handler, state)
	startReader(t, reader.Run)
	idle(2 * time.Second)
	if len(handler.values()) != 0 {
		t.Fatal("polled before the gate opened")
	}
	produce(t, &kgo.Record{Topic: changes, Key: []byte("t-1:w-1"), Value: []byte("{}")}, &kgo.Record{Topic: changes, Key: []byte("t-1:w-2"), Value: []byte("{}")})
	startReader(t, state.Run)
	waitFor(t, func() bool { return len(handler.values()) == 1 })
}

func TestStateReader_CatchesUpAndFollows(t *testing.T) {
	topic := createTopic(t, 1, true)
	change := func(key, outboxID string, value []byte) *kgo.Record {
		return &kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{{Key: outboxIDHeader, Value: []byte(outboxID)}}}
	}
	produce(t, change("t-1:w-1", "1", []byte("one")), change("t-1:w-2", "2", []byte("two")), change("t-1:w-3", "3", []byte("three")))
	var mutex sync.Mutex
	current := map[string]string{}
	reader := NewStateReader(StateSettings{Client: clientSettings(t), Topic: topic}, func(_ context.Context, records []Record) {
		mutex.Lock()
		defer mutex.Unlock()
		for _, record := range records {
			if record.Value == nil {
				delete(current, string(record.Key))
				continue
			}
			current[string(record.Key)] = string(record.Value)
		}
	})
	startReader(t, reader.Run)
	if err := reader.WaitUntilCaughtUp(testContext(t)); err != nil {
		t.Fatalf("catching up: %v", err)
	}
	snapshot := func() map[string]string {
		mutex.Lock()
		defer mutex.Unlock()
		return maps(current)
	}
	if len(snapshot()) != 3 {
		t.Fatalf("after catching up = %v", snapshot())
	}
	produce(t, change("t-1:w-4", "4", []byte("four")), change("t-1:w-1", "5", nil))
	waitFor(t, func() bool {
		state := snapshot()
		_, hasDeleted := state["t-1:w-1"]
		return len(state) == 3 && state["t-1:w-4"] == "four" && !hasDeleted
	})
}

func maps(source map[string]string) map[string]string {
	copied := make(map[string]string, len(source))
	for key, value := range source {
		copied[key] = value
	}
	return copied
}

func TestGroupReader_Run_RevokesBeforeRebalance(t *testing.T) {
	topic, group := createTopic(t, 2, false), uniqueName("group")
	first := &collectingHandler{respond: commitEverything}
	reader, _ := newTestReader(t, topic, group, first, nil)
	startReader(t, reader.Run)
	produce(t, valueRecord(topic, 0, "a"), valueRecord(topic, 1, "b"))
	waitFor(t, func() bool { return len(first.values()) == 2 })
	second := &collectingHandler{respond: commitEverything}
	joining, _ := newTestReader(t, topic, group, second, nil)
	startReader(t, joining.Run)
	waitFor(t, func() bool { return first.revocations() > 0 })
	first.mutex.Lock()
	moved := first.revoked[0]
	first.mutex.Unlock()
	if len(moved) != 1 {
		t.Fatalf("moved partitions = %v", moved)
	}
}

type syncBroadcaster struct {
	mutex  sync.Mutex
	events []live.Event
}

func (b *syncBroadcaster) Broadcast(event live.Event) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.events = append(b.events, event)
}

func (b *syncBroadcaster) count() int {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return len(b.events)
}

func TestTailReader_LeavesNoGroup(t *testing.T) {
	topic := createTopic(t, 2, false)
	_, admin := adminClient(t)
	before, err := admin.ListGroups(testContext(t))
	if err != nil {
		t.Fatalf("listing groups: %v", err)
	}
	broadcaster := &syncBroadcaster{}
	reader := NewTailReader(TailSettings{Client: clientSettings(t), Topic: topic}, broadcaster, &fakeSkips{})
	stop := startReader(t, reader.Run)
	waitFor(t, func() bool {
		produce(t, &kgo.Record{Topic: topic, Partition: 1, Key: []byte(uniqueName("t-1")), Value: []byte(enrichedSignalJSON)})
		idle(200 * time.Millisecond)
		return broadcaster.count() > 0
	})
	stop()
	after, err := admin.ListGroups(testContext(t))
	if err != nil {
		t.Fatalf("listing groups: %v", err)
	}
	for _, group := range after.Groups() {
		if slices.Contains(before.Groups(), group) {
			continue
		}
		offsets, err := admin.FetchOffsets(testContext(t), group)
		if _, holdsTopic := offsets.Lookup(topic, 1); err != nil || holdsTopic {
			t.Fatalf("group %s holds %s: %v", group, topic, err)
		}
	}
}

func TestStateReader_Run_MissingTopic(t *testing.T) {
	reader := NewStateReader(StateSettings{Client: clientSettings(t), Topic: uniqueName("missing")}, func(context.Context, []Record) {})
	if err := reader.Run(testContext(t)); err == nil {
		t.Fatal("missing topic accepted")
	}
}
