package consumer

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

const (
	rawSignalJSON      = `{"version":1,"source":"bluesky","external_id":"e-1","fingerprint":"fp-1","text":"hello","published_at":"2026-11-19T14:03:21Z"}`
	enrichedSignalJSON = `{"version":1,"tenant_id":"t-1","watch_ids":["w-1"],"signal":{"source":"github","fingerprint":"fp-9","text":"retry","url":"https://github.com/x","published_at":"2026-11-19T14:06:00Z"},"classification":{"topics":["go"],"sentiment":"neutral","summary":"short"},"classified_at":"2026-11-19T14:06:04Z","classifier":"openai/qwen"}`
	matchedSignalJSON  = `{"version":1,"signal":{"source":"hackernews","fingerprint":"fp-2","text":"hi"},"matches":[{"tenant_id":"t-1","watch_ids":["w-1"]}]}`
)

var errPlain = errors.New("plain failure")

type outageError struct{}

func (outageError) Error() string     { return "dependency down" }
func (outageError) Unavailable() bool { return true }

type fakeSkips struct {
	mutex   sync.Mutex
	reasons []string
}

func (f *fakeSkips) RecordSkipped(_, reason string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.reasons = append(f.reasons, reason)
}

func (f *fakeSkips) count() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return len(f.reasons)
}

type fakeClock struct {
	waits []time.Duration
	ticks chan time.Time
	now   time.Time
}

func (c *fakeClock) Now() time.Time {
	c.now = c.now.Add(time.Second)
	return c.now
}

func (c *fakeClock) After(duration time.Duration) <-chan time.Time {
	c.waits = append(c.waits, duration)
	fired := make(chan time.Time, 1)
	fired <- time.Time{}
	return fired
}

func (c *fakeClock) NewTicker(time.Duration) (<-chan time.Time, func()) {
	return c.ticks, func() {}
}

type passTracer struct{}

func (passTracer) ExtractHeaders(ctx context.Context, _ map[string]string) context.Context {
	return ctx
}

type fakeBatches struct {
	durations []time.Duration
	pauses    []string
}

func (f *fakeBatches) ObserveBatchDuration(topic string, duration time.Duration) {
	f.durations = append(f.durations, duration)
}

func (f *fakeBatches) CountPause(topic, reason string) { f.pauses = append(f.pauses, topic+"/"+reason) }

type fakeLag struct{ recorded map[int32]int64 }

func (f *fakeLag) RecordLag(_ string, partition int32, lag int64) { f.recorded[partition] = lag }

type fakeGroupClient struct {
	batches   [][]Record
	cancel    context.CancelFunc
	commits   []map[int32]int64
	paused    [][]int32
	rewound   []map[int32]int64
	resumed   [][]int32
	rebalance int
	commitErr error
	lagErr    error
}

func (c *fakeGroupClient) poll(context.Context) []Record {
	if len(c.batches) == 0 {
		c.cancel()
		return nil
	}
	next := c.batches[0]
	c.batches = c.batches[1:]
	return next
}

func (c *fakeGroupClient) commitOffsets(_ context.Context, offsets map[int32]int64) error {
	c.commits = append(c.commits, offsets)
	return c.commitErr
}

func (c *fakeGroupClient) pause(partitions []int32) { c.paused = append(c.paused, partitions) }
func (c *fakeGroupClient) rewindOffsets(offsets map[int32]int64) {
	c.rewound = append(c.rewound, offsets)
}
func (c *fakeGroupClient) resumePartitions(partitions []int32) {
	c.resumed = append(c.resumed, partitions)
}
func (c *fakeGroupClient) allowRebalance() { c.rebalance++ }
func (c *fakeGroupClient) measureLag(context.Context) (map[int32]int64, error) {
	return map[int32]int64{0: 7}, c.lagErr
}

type scriptedHandler struct {
	mutex   sync.Mutex
	calls   [][]Record
	respond func(call int, records []Record) (BatchResult, error)
	revoked []int32
}

func (h *scriptedHandler) HandleBatch(_ context.Context, records []Record) (BatchResult, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.calls = append(h.calls, records)
	return h.respond(len(h.calls), records)
}

func (h *scriptedHandler) RevokePartitions(partitions []int32) { h.revoked = partitions }

type fakeGate struct{ err error }

func (g fakeGate) WaitUntilCaughtUp(context.Context) error { return g.err }

type readerRig struct {
	reader  *GroupReader
	client  *fakeGroupClient
	clock   *fakeClock
	skips   *fakeSkips
	lag     *fakeLag
	batches *fakeBatches
	logs    *bytes.Buffer
	handler *scriptedHandler
	ctx     context.Context
}

func newReaderRig(handler *scriptedHandler, batches ...[]Record) *readerRig {
	ctx, cancel := context.WithCancel(context.Background())
	rig := &readerRig{
		client: &fakeGroupClient{batches: batches, cancel: cancel}, clock: &fakeClock{ticks: make(chan time.Time, 1)},
		skips: &fakeSkips{}, lag: &fakeLag{recorded: map[int32]int64{}}, batches: &fakeBatches{}, logs: &bytes.Buffer{}, handler: handler, ctx: ctx,
	}
	settings := GroupSettings{Topic: "signals.raw", Group: "radar-match", Backoff: func(failures int) time.Duration { return time.Duration(failures) * time.Second }}
	observers := ReaderObservers{Tracer: passTracer{}, Lag: rig.lag, Skips: rig.skips, Batches: rig.batches, Logger: slog.New(slog.NewTextHandler(rig.logs, nil))}
	rig.reader = NewGroupReader(settings, handler, observers, rig.clock)
	return rig
}

func records(partition int32, offsets ...int64) []Record {
	batch := make([]Record, 0, len(offsets))
	for _, offset := range offsets {
		batch = append(batch, Record{Topic: "signals.raw", Partition: partition, Offset: offset, Value: []byte(rawSignalJSON), Headers: map[string]string{}})
	}
	return batch
}

func TestGroupReader_Run_BackoffOnFakeClock(t *testing.T) {
	batch := records(0, 4, 5)
	handler := &scriptedHandler{respond: func(call int, records []Record) (BatchResult, error) {
		if call <= 2 {
			return BatchResult{PausedPartitions: []int32{0}}, nil
		}
		return commitEveryOffset(records), nil
	}}
	rig := newReaderRig(handler, batch, batch, batch)
	if err := rig.reader.consumeFrom(rig.ctx, rig.client); err != nil {
		t.Fatalf("run: %v", err)
	}
	if !reflect.DeepEqual(rig.clock.waits, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("waits = %v", rig.clock.waits)
	}
	if len(rig.client.paused) != 2 || len(rig.client.resumed) != 2 || rig.client.rewound[0][0] != 4 || rig.skips.count() != 0 {
		t.Fatalf("paused %v resumed %v rewound %v", rig.client.paused, rig.client.resumed, rig.client.rewound)
	}
	if last := rig.client.commits[len(rig.client.commits)-1]; last[0] != 6 || rig.client.rebalance != 4 {
		t.Fatalf("commits %v rebalance %d", rig.client.commits, rig.client.rebalance)
	}
	if want := []string{"signals.raw/" + unavailableReason, "signals.raw/" + unavailableReason}; !reflect.DeepEqual(rig.batches.pauses, want) {
		t.Fatalf("pauses = %v, want %v", rig.batches.pauses, want)
	}
}

func TestGroupReader_Run_ObservesDurationOfEveryNonEmptyBatch(t *testing.T) {
	handler := &scriptedHandler{respond: func(_ int, records []Record) (BatchResult, error) { return commitEveryOffset(records), nil }}
	rig := newReaderRig(handler, records(0, 0, 1), nil, records(0, 2))
	_ = rig.reader.consumeFrom(rig.ctx, rig.client)
	if want := []time.Duration{time.Second, time.Second}; !reflect.DeepEqual(rig.batches.durations, want) {
		t.Fatalf("durations = %v, want %v", rig.batches.durations, want)
	}
}

func TestGroupReader_Run_SkipsPoisonAfterRetries(t *testing.T) {
	handler := &scriptedHandler{respond: func(_ int, records []Record) (BatchResult, error) {
		for _, record := range records {
			if record.Offset == 1 {
				return BatchResult{}, errPlain
			}
		}
		return commitEveryOffset(records), nil
	}}
	rig := newReaderRig(handler, records(0, 0, 1, 2))
	_ = rig.reader.consumeFrom(rig.ctx, rig.client)
	if len(rig.clock.waits) != plainRetries || rig.clock.waits[4] != 5*time.Second || len(handler.calls) != 1+plainRetries+3+1 {
		t.Fatalf("waits %v calls %d", rig.clock.waits, len(handler.calls))
	}
	if rig.skips.count() != 1 || rig.skips.reasons[0] != poisonReason || rig.client.commits[0][0] != 3 || !strings.Contains(rig.logs.String(), "offset=1") {
		t.Fatalf("skips %v commits %v logs %s", rig.skips.reasons, rig.client.commits, rig.logs.String())
	}
}

func TestGroupReader_Run_PausesDuringRecordByRecordPass(t *testing.T) {
	handler := &scriptedHandler{respond: func(_ int, records []Record) (BatchResult, error) {
		if len(records) != 1 {
			return BatchResult{}, errPlain
		}
		if records[0].Partition == 1 && records[0].Offset == 1 {
			return BatchResult{PausedPartitions: []int32{1}, PauseCause: errPlain}, nil
		}
		return commitEveryOffset(records), nil
	}}
	rig := newReaderRig(handler, append(records(1, 0, 1, 2), records(0, 3)...))
	_ = rig.reader.consumeFrom(rig.ctx, rig.client)
	if !reflect.DeepEqual(rig.client.paused, [][]int32{{1}}) || rig.client.rewound[0][1] != 1 || rig.client.commits[0][1] != 1 || rig.client.commits[0][0] != 4 || rig.skips.count() != 0 {
		t.Fatalf("paused %v rewound %v commits %v", rig.client.paused, rig.client.rewound, rig.client.commits)
	}
	if logs := rig.logs.String(); !strings.Contains(logs, `msg="consumer paused"`) || !strings.Contains(logs, "partitions=[1]") || !strings.Contains(logs, errPlain.Error()) {
		t.Fatalf("logs = %s", logs)
	}
}

func TestGroupReader_Run_IdleLagGateAndCancel(t *testing.T) {
	handler := &scriptedHandler{respond: func(int, []Record) (BatchResult, error) { return BatchResult{}, nil }}
	rig := newReaderRig(handler, nil)
	rig.clock.ticks <- time.Time{}
	rig.reader.settings.Gate = fakeGate{}
	_ = rig.reader.consumeFrom(rig.ctx, rig.client)
	if len(handler.calls) < 1 || handler.calls[0] != nil || rig.lag.recorded[0] != 7 || len(rig.client.commits) != 0 {
		t.Fatalf("calls %v lag %v", handler.calls, rig.lag.recorded)
	}
	rig.reader.settings.Gate = fakeGate{err: context.Canceled}
	if err := rig.reader.consumeFrom(context.Background(), rig.client); !errors.Is(err, context.Canceled) {
		t.Fatalf("gate error = %v", err)
	}
}

func TestGroupReader_Run_SkipsLagCheckWhenMeasuringFails(t *testing.T) {
	handler := &scriptedHandler{respond: func(int, []Record) (BatchResult, error) { return BatchResult{}, nil }}
	idle := make([][]Record, stalledLagTicks+1)
	rig := newReaderRig(handler, idle...)
	rig.client.lagErr = errPlain
	rig.clock.ticks = make(chan time.Time, stalledLagTicks)
	for range stalledLagTicks {
		rig.clock.ticks <- time.Time{}
	}
	if err := rig.reader.consumeFrom(rig.ctx, rig.client); errors.Is(err, ErrConsumerStalled) {
		t.Fatalf("error = %v", err)
	}
	if len(rig.lag.recorded) != 0 || !strings.Contains(rig.logs.String(), `msg="measuring lag failed"`) {
		t.Fatalf("lag %v logs %s", rig.lag.recorded, rig.logs.String())
	}
}

func TestGroupReader_Run_FailsWhenStalledWithLag(t *testing.T) {
	handler := &scriptedHandler{respond: func(int, []Record) (BatchResult, error) { return BatchResult{}, nil }}
	idle := make([][]Record, stalledLagTicks+1)
	rig := newReaderRig(handler, idle...)
	rig.clock.ticks = make(chan time.Time, stalledLagTicks)
	for range stalledLagTicks {
		rig.clock.ticks <- time.Time{}
	}
	if err := rig.reader.consumeFrom(rig.ctx, rig.client); !errors.Is(err, ErrConsumerStalled) {
		t.Fatalf("error = %v", err)
	}
}

func TestGroupReader_Run_KeepsRunningWhileRecordsArrive(t *testing.T) {
	handler := &scriptedHandler{respond: func(int, []Record) (BatchResult, error) { return BatchResult{}, nil }}
	batches := make([][]Record, 0, stalledLagTicks)
	for offset := range int64(stalledLagTicks) {
		batches = append(batches, records(0, offset))
	}
	rig := newReaderRig(handler, batches...)
	rig.clock.ticks = make(chan time.Time, stalledLagTicks)
	for range stalledLagTicks {
		rig.clock.ticks <- time.Time{}
	}
	if err := rig.reader.consumeFrom(rig.ctx, rig.client); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestGroupReader_Run_StopsRetryingWhenCanceled(t *testing.T) {
	handler := &scriptedHandler{}
	rig := newReaderRig(handler, records(0, 0))
	handler.respond = func(int, []Record) (BatchResult, error) {
		rig.client.cancel()
		return BatchResult{}, errPlain
	}
	_ = rig.reader.consumeFrom(rig.ctx, rig.client)
	if len(handler.calls) != 1 || len(rig.client.commits) != 0 || rig.skips.count() != 0 {
		t.Fatalf("calls %d commits %v", len(handler.calls), rig.client.commits)
	}
}

func TestGroupReader_Run_LogsCommitFailure(t *testing.T) {
	handler := &scriptedHandler{respond: func(_ int, records []Record) (BatchResult, error) { return commitEveryOffset(records), nil }}
	rig := newReaderRig(handler, records(0, 0))
	rig.client.commitErr = errPlain
	_ = rig.reader.consumeFrom(rig.ctx, rig.client)
	if !strings.Contains(rig.logs.String(), "committing offsets failed") {
		t.Fatalf("logs = %s", rig.logs.String())
	}
}

func TestGroupReader_Revoke_DelegatesToHandler(t *testing.T) {
	handler := &scriptedHandler{}
	rig := newReaderRig(handler)
	rig.reader.revoke(context.Background(), nil, map[string][]int32{"signals.raw": {3}, "other": {9}})
	if !reflect.DeepEqual(handler.revoked, []int32{3}) {
		t.Fatalf("revoked = %v", handler.revoked)
	}
	plain := NewGroupReader(GroupSettings{Topic: "signals.raw"}, &MatchHandler{}, ReaderObservers{}, rig.clock)
	plain.revoke(context.Background(), nil, map[string][]int32{"signals.raw": {1}})
}

func TestReaders_Run_RequireTLS(t *testing.T) {
	ctx := context.Background()
	runs := map[string]func() error{
		"group": func() error {
			return NewGroupReader(GroupSettings{}, &MatchHandler{}, ReaderObservers{}, &fakeClock{}).Run(ctx)
		},
		"state": func() error { return NewStateReader(StateSettings{}, nil).Run(ctx) },
		"tail":  func() error { return NewTailReader(TailSettings{}, nil, nil).Run(ctx) },
	}
	for name, run := range runs {
		if err := run(); !errors.Is(err, ErrMissingTLS) {
			t.Fatalf("%s = %v", name, err)
		}
	}
	broken := ClientSettings{Brokers: []string{"not a broker:x:y"}, TLS: &tls.Config{}}
	failing := map[string]error{
		"group": NewGroupReader(GroupSettings{Client: broken}, &MatchHandler{}, ReaderObservers{}, &fakeClock{}).Run(ctx),
		"state": NewStateReader(StateSettings{Client: broken}, nil).Run(ctx),
		"tail":  NewTailReader(TailSettings{Client: broken}, nil, nil).Run(ctx),
	}
	for name, err := range failing {
		if err == nil || errors.Is(err, ErrMissingTLS) {
			t.Fatalf("%s with broken broker = %v", name, err)
		}
	}
	options, err := buildClientOptions(ClientSettings{Brokers: []string{"localhost:1"}, TLS: &tls.Config{}})
	if err != nil || len(options) != 4 {
		t.Fatalf("options %d, err %v", len(options), err)
	}
}

type fakeStateClient struct {
	batches [][]Record
	pending map[int32]int64
	err     error
	cancel  context.CancelFunc
}

func (c *fakeStateClient) poll(context.Context) []Record {
	if len(c.batches) == 0 {
		c.cancel()
		return nil
	}
	next := c.batches[0]
	c.batches = c.batches[1:]
	return next
}

func (c *fakeStateClient) listPending(context.Context) (map[int32]int64, error) {
	return c.pending, c.err
}

func change(key string, outboxID string, offset int64, value []byte) Record {
	return Record{Topic: "catalog.watches", Key: []byte(key), Value: value, Offset: offset, Headers: map[string]string{outboxIDHeader: outboxID}}
}

func runState(t *testing.T, client *fakeStateClient) ([]Record, *StateReader) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	client.cancel = cancel
	var applied []Record
	reader := NewStateReader(StateSettings{Topic: "catalog.watches"}, func(_ context.Context, records []Record) { applied = append(applied, records...) })
	if err := reader.followFrom(ctx, client); err != nil {
		t.Fatalf("run: %v", err)
	}
	return applied, reader
}

func TestStateReader_Run_IgnoresOlderOutboxID(t *testing.T) {
	client := &fakeStateClient{pending: map[int32]int64{0: 2}, batches: [][]Record{{change("t-1:w-1", "5", 0, []byte("{}")), change("t-1:w-1", "4", 1, []byte("{}"))}}}
	applied, reader := runState(t, client)
	if len(applied) != 1 || applied[0].Headers[outboxIDHeader] != "5" || reader.WaitUntilCaughtUp(context.Background()) != nil {
		t.Fatalf("applied = %v", applied)
	}
}

func TestStateReader_Run_TombstoneKeepsOutboxID(t *testing.T) {
	client := &fakeStateClient{pending: map[int32]int64{0: 10}, batches: [][]Record{
		{change("t-1:w-1", "7", 0, nil)}, {change("t-1:w-1", "6", 1, []byte("{}")), {Key: []byte("t-1:w-2"), Value: []byte("{}"), Offset: 2}},
	}}
	applied, _ := runState(t, client)
	if len(applied) != 2 || applied[0].Value != nil || string(applied[1].Key) != "t-1:w-2" {
		t.Fatalf("applied = %v", applied)
	}
}

func TestStateReader_Run_CaughtUpAndErrors(t *testing.T) {
	client := &fakeStateClient{pending: map[int32]int64{0: 5}, batches: [][]Record{{change("t-1:w-1", "1", 1, []byte("{}"))}}}
	ctx, cancel := context.WithCancel(context.Background())
	client.cancel = cancel
	reader := NewStateReader(StateSettings{Topic: "catalog.watches"}, func(context.Context, []Record) {})
	waiting, stop := context.WithCancel(context.Background())
	stop()
	if err := reader.WaitUntilCaughtUp(waiting); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait before catching up = %v", err)
	}
	_ = reader.followFrom(ctx, client)
	if err := reader.WaitUntilCaughtUp(context.Background()); err != nil {
		t.Fatalf("caught up after idle poll: %v", err)
	}
	failing := &fakeStateClient{err: errPlain}
	if err := NewStateReader(StateSettings{Topic: "catalog.watches"}, nil).followFrom(context.Background(), failing); !errors.Is(err, errPlain) {
		t.Fatalf("listing error = %v", err)
	}
}

type fakeMatcher struct {
	batch   []matching.RawSignal
	failure error
}

func (f *fakeMatcher) MatchBatch(_ context.Context, batch []matching.RawSignal) (matching.MatchReport, error) {
	f.batch = batch
	return matching.MatchReport{}, f.failure
}

func TestMatchHandler_HandleBatch_SkipsUndecodable(t *testing.T) {
	matcher, skips := &fakeMatcher{}, &fakeSkips{}
	batch := append(records(0, 0, 2), Record{Topic: "signals.raw", Partition: 0, Offset: 1, Value: []byte("{oops")})
	result, err := NewMatchHandler(matcher, skips).HandleBatch(context.Background(), batch)
	if err != nil || len(matcher.batch) != 2 || skips.count() != 1 || result.CommitOffsets[0] != 3 {
		t.Fatalf("result %v err %v batch %d skips %d", result, err, len(matcher.batch), skips.count())
	}
	matcher.batch = nil
	result, _ = NewMatchHandler(matcher, skips).HandleBatch(context.Background(), []Record{{Topic: "signals.raw", Offset: 9, Value: []byte("x")}})
	if matcher.batch != nil || result.CommitOffsets[0] != 10 {
		t.Fatalf("all undecodable: %v", result)
	}
	matcher.failure = outageError{}
	if result, err := NewMatchHandler(matcher, skips).HandleBatch(context.Background(), records(4, 0)); err != nil || !reflect.DeepEqual(result.PausedPartitions, []int32{4}) || !errors.As(result.PauseCause, new(outageError)) {
		t.Fatalf("outage: %v %v", result, err)
	}
	matcher.failure = errPlain
	if _, err := NewMatchHandler(matcher, skips).HandleBatch(context.Background(), records(4, 0)); !errors.Is(err, errPlain) {
		t.Fatalf("plain = %v", err)
	}
}

func readEventsExample(t *testing.T, section string) []byte {
	t.Helper()
	file, err := os.Open(filepath.Join("..", "..", "..", "docs", "events.md"))
	if err != nil {
		t.Fatalf("events doc: %v", err)
	}
	defer file.Close()
	var example strings.Builder
	isInSection, isInBlock := false, false
	for scanner := bufio.NewScanner(file); scanner.Scan(); {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "## "):
			isInSection = line == "## "+section
		case isInSection && line == "```json":
			isInBlock = true
		case isInBlock && line == "```":
			return []byte(example.String())
		case isInBlock:
			example.WriteString(line + "\n")
		}
	}
	t.Fatalf("no example for %s", section)
	return nil
}

func TestMatchHandler_HandleBatch_DecodesEventsExample(t *testing.T) {
	matcher := &fakeMatcher{}
	_, err := NewMatchHandler(matcher, &fakeSkips{}).HandleBatch(context.Background(), []Record{{Topic: "signals.raw", Value: readEventsExample(t, "signals.raw")}})
	want := matching.RawSignal{
		Source: "bluesky", ExternalID: "did:plc:abc123/3k2xyz", Fingerprint: "5f2b8c0e9d1a4b7c6e3f2a1b0c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d",
		URL: "https://bsky.app/profile/did:plc:abc123/post/3k2xyz", AuthorHandle: "gopher.bsky.social", Language: "en",
		Text:  "We are hiring a Go backend engineer, remote in Brazil.",
		Times: matching.SignalTimes{PublishedAt: time.Date(2026, 11, 19, 14, 3, 21, 123456789, time.UTC), ReceivedAt: time.Date(2026, 11, 19, 14, 3, 22, 1, time.UTC)},
	}
	if err != nil || len(matcher.batch) != 1 || !reflect.DeepEqual(matcher.batch[0], want) {
		t.Fatalf("err %v, batch %+v", err, matcher.batch)
	}
}

type fakeEnricher struct {
	mutex    sync.Mutex
	inFlight atomic.Int32
	peak     atomic.Int32
	release  chan struct{}
	calls    int
	failures map[string]error
}

func (f *fakeEnricher) Enrich(_ context.Context, record enrichment.MatchedSignal) (enrichment.Outcome, error) {
	current := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for peak := f.peak.Load(); current > peak && !f.peak.CompareAndSwap(peak, current); peak = f.peak.Load() {
	}
	if f.release != nil {
		<-f.release
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.calls++
	return enrichment.OutcomeEnriched, f.failures[record.Signal.Fingerprint]
}

func matched(partition int32, offset int64, fingerprint string) Record {
	value := strings.Replace(matchedSignalJSON, "fp-2", fingerprint, 1)
	return Record{Topic: "signals.matched", Partition: partition, Offset: offset, Value: []byte(value)}
}

func TestEnrichHandler_HandleBatch_PausesWhenUnavailable(t *testing.T) {
	enricher := &fakeEnricher{failures: map[string]error{"bad": fmt.Errorf("classifying: %w", enrichment.ErrClassifierUnavailable)}}
	skips := &fakeSkips{}
	batch := []Record{matched(1, 7, "ok"), matched(2, 3, "bad"), matched(2, 4, "later"), {Topic: "signals.matched", Partition: 1, Offset: 8, Value: []byte("nope")}}
	result, err := NewEnrichHandler(enricher, 2, skips).HandleBatch(context.Background(), batch)
	if err != nil || !reflect.DeepEqual(result.PausedPartitions, []int32{2}) || result.CommitOffsets[1] != 9 || skips.count() != 1 || !errors.Is(result.PauseCause, enrichment.ErrClassifierUnavailable) {
		t.Fatalf("result %+v err %v", result, err)
	}
	if _, isCommitted := result.CommitOffsets[2]; isCommitted {
		t.Fatalf("partition 2 committed: %v", result.CommitOffsets)
	}
	enricher.failures["bad"] = enrichment.ErrClassificationInProgress
	if result, _ := NewEnrichHandler(enricher, 0, skips).HandleBatch(context.Background(), batch[1:2]); len(result.PausedPartitions) != 1 {
		t.Fatalf("in progress = %+v", result)
	}
	enricher.failures["bad"] = errPlain
	if _, err := NewEnrichHandler(enricher, 2, skips).HandleBatch(context.Background(), batch); !errors.Is(err, errPlain) {
		t.Fatalf("plain = %v", err)
	}
}

func TestEnrichHandler_HandleBatch_ParallelBounded(t *testing.T) {
	enricher := &fakeEnricher{release: make(chan struct{}), failures: map[string]error{}}
	batch := make([]Record, 0, 10)
	for index := range 10 {
		batch = append(batch, matched(int32(index%3), int64(index), fmt.Sprintf("fp-%d", index)))
	}
	done := make(chan BatchResult)
	go func() {
		result, _ := NewEnrichHandler(enricher, 4, &fakeSkips{}).HandleBatch(context.Background(), batch)
		done <- result
	}()
	deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for enricher.inFlight.Load() < 4 && deadline.Err() == nil {
		runtime.Gosched()
	}
	close(enricher.release)
	result := <-done
	if enricher.peak.Load() != 4 || enricher.calls != 10 || result.CommitOffsets[0] != 10 {
		t.Fatalf("peak %d calls %d result %v", enricher.peak.Load(), enricher.calls, result)
	}
}

type fakeStore struct {
	stored  []indexing.EnrichedSignal
	failure error
}

func (f *fakeStore) StoreBatch(_ context.Context, records []indexing.EnrichedSignal) (indexing.StoreReport, error) {
	f.stored = records
	return indexing.StoreReport{}, f.failure
}

func enriched(partition int32, offset int64) Record {
	return Record{Topic: "signals.enriched", Partition: partition, Offset: offset, Key: []byte("t-1:fp-9"), Value: []byte(enrichedSignalJSON)}
}

func TestIndexHandler_HandleBatch_PausesOnOutage(t *testing.T) {
	store := &fakeStore{failure: fmt.Errorf("writing: %w", outageError{})}
	handler := NewIndexHandler(store, &fakeSkips{})
	result, err := handler.HandleBatch(context.Background(), []Record{enriched(3, 0), enriched(5, 1)})
	if err != nil || !reflect.DeepEqual(result.PausedPartitions, []int32{3, 5}) || len(result.CommitOffsets) != 0 {
		t.Fatalf("result %+v err %v", result, err)
	}
	store.failure = nil
	result, _ = handler.HandleBatch(context.Background(), []Record{enriched(3, 0)})
	signal := store.stored[0]
	if result.CommitOffsets[3] != 1 || signal.Classification.Classifier != "openai/qwen" || signal.Signal.Fingerprint != "fp-9" || signal.Classification.Topics[0] != "go" {
		t.Fatalf("stored %+v", signal)
	}
	if result, _ := handler.HandleBatch(context.Background(), nil); len(result.CommitOffsets) != 0 {
		t.Fatalf("empty = %+v", result)
	}
}

type fakeEvaluator struct {
	signals []alerting.EnrichedSignal
	spikes  []alerting.Spike
	failure error
}

func (f *fakeEvaluator) EvaluateBatch(_ context.Context, records []alerting.EnrichedSignal) (int, error) {
	f.signals = records
	return len(records), f.failure
}

func (f *fakeEvaluator) EvaluateSpikes(_ context.Context, spikes []alerting.Spike) (int, error) {
	f.spikes = spikes
	return len(spikes), f.failure
}

func TestAlertHandler_HandleBatch_PausesOnOutage(t *testing.T) {
	evaluator := &fakeEvaluator{failure: outageError{}}
	handler := NewAlertHandler(evaluator, &fakeSkips{})
	if result, err := handler.HandleBatch(context.Background(), []Record{enriched(1, 4)}); err != nil || !reflect.DeepEqual(result.PausedPartitions, []int32{1}) {
		t.Fatalf("outage: %+v %v", result, err)
	}
	evaluator.failure = nil
	result, _ := handler.HandleBatch(context.Background(), []Record{enriched(1, 4), {Topic: "signals.enriched", Partition: 1, Offset: 5, Value: []byte("bad")}})
	if result.CommitOffsets[1] != 6 || evaluator.signals[0].Classification.Summary != "short" || len(evaluator.signals) != 1 {
		t.Fatalf("result %+v signals %+v", result, evaluator.signals)
	}
	if result, _ := handler.HandleBatch(context.Background(), []Record{{Topic: "signals.enriched", Value: []byte("bad")}}); result.CommitOffsets[0] != 1 {
		t.Fatalf("all undecodable = %+v", result)
	}
}

func TestSpikeHandler_HandleBatch(t *testing.T) {
	evaluator := &fakeEvaluator{}
	handler := NewSpikeHandler(evaluator, &fakeSkips{})
	value := `{"version":1,"tenant_id":"t-1","watch_id":"w-1","hour":"2026-11-19T14:00:00Z","recent_count":40,"baseline_average":3.5}`
	result, err := handler.HandleBatch(context.Background(), []Record{{Topic: "signals.spikes", Offset: 2, Value: []byte(value)}})
	if err != nil || result.CommitOffsets[0] != 3 || evaluator.spikes[0].RecentCount != 40 || evaluator.spikes[0].BaselineAverage != 3.5 {
		t.Fatalf("result %+v spikes %+v", result, evaluator.spikes)
	}
	if result, _ := handler.HandleBatch(context.Background(), []Record{{Topic: "signals.spikes", Value: []byte("bad")}}); result.CommitOffsets[0] != 1 {
		t.Fatalf("undecodable = %+v", result)
	}
}

type fakeArchiver struct {
	inputs  []archiving.ArchiveInput
	offsets map[int32]int64
	failure error
	revoked []int32
}

func (f *fakeArchiver) ArchiveRecords(_ context.Context, input archiving.ArchiveInput) (map[int32]int64, error) {
	f.inputs = append(f.inputs, input)
	return f.offsets, f.failure
}

func (f *fakeArchiver) RevokePartitions(partitions []int32) { f.revoked = partitions }

func TestArchiveHandler_HandleBatch_PassesRecords(t *testing.T) {
	archiver := &fakeArchiver{offsets: map[int32]int64{2: 13}}
	batch := records(2, 10, 11, 12)
	batch[1].Headers = map[string]string{replayedHeader: "true"}
	result, err := NewArchiveHandler(archiver).HandleBatch(context.Background(), batch)
	input := archiver.inputs[0]
	if err != nil || len(archiver.inputs) != 1 || input.Partition != 2 || len(input.Records) != 3 || !input.Records[1].IsReplayed || input.Records[0].IsReplayed {
		t.Fatalf("inputs %+v err %v", archiver.inputs, err)
	}
	if !reflect.DeepEqual(result.CommitOffsets, map[int32]int64{2: 13}) {
		t.Fatalf("commits = %v", result.CommitOffsets)
	}
}

func TestArchiveHandler_HandleBatch_EmptyCall(t *testing.T) {
	archiver := &fakeArchiver{offsets: map[int32]int64{4: 20}}
	result, err := NewArchiveHandler(archiver).HandleBatch(context.Background(), nil)
	if err != nil || len(archiver.inputs) != 1 || len(archiver.inputs[0].Records) != 0 || result.CommitOffsets[4] != 20 {
		t.Fatalf("inputs %+v result %+v", archiver.inputs, result)
	}
	archiver.failure = outageError{}
	if result, err := NewArchiveHandler(archiver).HandleBatch(context.Background(), nil); err != nil || len(result.PausedPartitions) != 0 {
		t.Fatalf("empty outage = %+v %v", result, err)
	}
}

func TestArchiveHandler_HandleBatch_Failures(t *testing.T) {
	archiver := &fakeArchiver{failure: outageError{}}
	result, err := NewArchiveHandler(archiver).HandleBatch(context.Background(), append(records(1, 0), records(2, 0)...))
	if err != nil || !reflect.DeepEqual(result.PausedPartitions, []int32{1, 2}) || !errors.As(result.PauseCause, new(outageError)) {
		t.Fatalf("outage = %+v %v", result, err)
	}
	archiver.failure = errPlain
	if _, err := NewArchiveHandler(archiver).HandleBatch(context.Background(), records(1, 0)); !errors.Is(err, errPlain) {
		t.Fatalf("plain = %v", err)
	}
}

func TestArchiveHandler_RevokePartitions_Delegates(t *testing.T) {
	archiver := &fakeArchiver{}
	NewArchiveHandler(archiver).RevokePartitions([]int32{3})
	if !reflect.DeepEqual(archiver.revoked, []int32{3}) {
		t.Fatalf("revoked = %v", archiver.revoked)
	}
}

type fakeBroadcaster struct{ events []live.Event }

func (f *fakeBroadcaster) Broadcast(event live.Event) { f.events = append(f.events, event) }

func TestTailReader_DropsRepeatedKey(t *testing.T) {
	broadcaster, skips := &fakeBroadcaster{}, &fakeSkips{}
	reader := NewTailReader(TailSettings{Topic: "signals.enriched"}, broadcaster, skips)
	reader.deliver([]Record{enriched(0, 1), enriched(3, 2), {Topic: "signals.enriched", Key: []byte("t-1:bad"), Value: []byte("bad")}})
	if len(broadcaster.events) != 1 || skips.count() != 1 {
		t.Fatalf("events %d skips %d", len(broadcaster.events), skips.count())
	}
}

func TestTailReader_RemovesTenantID(t *testing.T) {
	broadcaster := &fakeBroadcaster{}
	NewTailReader(TailSettings{}, broadcaster, &fakeSkips{}).deliver([]Record{enriched(0, 1)})
	event := broadcaster.events[0]
	var payload map[string]any
	if err := json.Unmarshal(event.Payload, &payload); err != nil || event.TenantID != "t-1" || event.WatchIDs[0] != "w-1" {
		t.Fatalf("event %+v err %v", event, err)
	}
	if _, hasTenant := payload["tenant_id"]; hasTenant || payload["id"] != "fp-9" || payload["text"] != "retry" || payload["sentiment"] != "neutral" {
		t.Fatalf("payload = %s", event.Payload)
	}
}

func TestTailReader_SkipsWithdrawals(t *testing.T) {
	broadcaster, skips := &fakeBroadcaster{}, &fakeSkips{}
	withdrawal := Record{Topic: "signals.enriched", Key: []byte(":fp-gone"), Value: []byte(`{"version":1,"signal":{"source":"document","fingerprint":"fp-gone","kind":"withdrawn"}}`)}
	NewTailReader(TailSettings{}, broadcaster, skips).deliver([]Record{withdrawal})
	if len(broadcaster.events) != 0 || skips.count() != 0 {
		t.Fatalf("events %d skips %d", len(broadcaster.events), skips.count())
	}
}

func TestRecentKeys_EvictsOldest(t *testing.T) {
	recent := newRecentKeys(2)
	for _, key := range []string{"a", "b", "c"} {
		if !recent.rememberKey(key) {
			t.Fatalf("%s seen too early", key)
		}
	}
	if !recent.rememberKey("a") || recent.rememberKey("c") {
		t.Fatal("eviction order wrong")
	}
}

type fakeDecrypter struct{}

func (fakeDecrypter) Decrypt(sealed []byte) ([]byte, error) {
	plain, isSealed := strings.CutPrefix(string(sealed), "sealed:")
	if !isSealed {
		return nil, errors.New("message authentication failed")
	}
	return []byte(plain), nil
}

func TestRuleChangeDecoder_DecryptsSecret(t *testing.T) {
	decoder := NewRuleChangeDecoder(fakeDecrypter{})
	sealed := `{"version":1,"watch_id":"w-1","kind":"match","destination":"https://hooks.example.com","filters":{"topic":"go","is_job_posting_only":true},"is_enabled":true,"secret_ciphertext":"` + base64.StdEncoding.EncodeToString([]byte("sealed:whsec_1")) + `"}`
	tampered := strings.Replace(sealed, "c2VhbGVkOndoc2VjXzE=", "dGFtcGVyZWQ=", 1)
	email := `{"version":1,"kind":"email","destination":"ops@example.com"}`
	changes, err := decoder.DecodeRuleChanges([]Record{
		{Key: []byte("t-1:r-1"), Value: []byte(sealed)}, {Key: []byte("t-1:r-2"), Value: []byte(tampered)},
		{Key: []byte("t-1:r-3")}, {Key: []byte("t-1:r-4"), Value: []byte(email)}, {Key: []byte("bad"), Value: []byte(email)}, {Key: []byte("t-1:r-5"), Value: []byte("x")},
	})
	want := alerting.RuleChange{TenantID: "t-1", RuleID: "r-1", WatchID: "w-1", Kind: "match", Destination: "https://hooks.example.com", Filters: alert.Filters{Topic: "go", IsJobPostingOnly: true}, IsEnabled: true, Secret: "whsec_1", ChangedAt: time.Unix(0, 0).UTC()}
	if len(changes) != 3 || !reflect.DeepEqual(changes[0], want) || !changes[1].IsDeleted || changes[2].Secret != "" {
		t.Fatalf("changes = %+v", changes)
	}
	if err == nil || !strings.Contains(err.Error(), "decrypting secret of rule r-2") || !errors.Is(err, errMalformed) {
		t.Fatalf("err = %v", err)
	}
}

func TestDecodeWatchChange_Records(t *testing.T) {
	value := `{"version":1,"name":"Go","query":"golang","sources":["bluesky"],"is_enabled":true}`
	changes, failures := decodeEach([]Record{
		{Key: []byte("t-1:w-1"), Value: []byte(value)}, {Key: []byte("t-1:w-2")}, {Key: []byte("t-1:"), Value: []byte(value)}, {Key: []byte("t-1:w-3"), Value: []byte("x")},
	}, decodeWatchChange)
	err := errors.Join(failures...)
	if len(changes) != 2 || changes[0].Query != "golang" || changes[0].WatchID != "w-1" || !changes[1].IsDeleted || !errors.Is(err, errMalformed) {
		t.Fatalf("changes %+v err %v", changes, err)
	}
}

type fakeDisabler struct {
	inputs  []rulebook.FailingRuleInput
	failure error
}

func (f *fakeDisabler) DisableFailingRule(_ context.Context, input rulebook.FailingRuleInput) error {
	f.inputs = append(f.inputs, input)
	return f.failure
}

func TestRuleFailureHandler_HandleBatch(t *testing.T) {
	disabler, skips := &fakeDisabler{}, &fakeSkips{}
	handler := NewRuleFailureHandler(disabler, skips)
	batch := []Record{
		{Topic: "alerts.rule-failures", Partition: 1, Offset: 4, Value: []byte(`{"tenant_id":"t-1","rule_id":"r-1"}`)},
		{Topic: "alerts.rule-failures", Partition: 1, Offset: 5, Value: []byte("bad")},
	}
	result, err := handler.HandleBatch(context.Background(), batch)
	if err != nil || result.CommitOffsets[1] != 6 || skips.count() != 1 || disabler.inputs[0] != (rulebook.FailingRuleInput{TenantID: "t-1", RuleID: "r-1", RequestID: "alerts.rule-failures-1-4"}) {
		t.Fatalf("result %+v inputs %+v", result, disabler.inputs)
	}
	disabler.failure = outageError{}
	if result, _ := handler.HandleBatch(context.Background(), batch[:1]); !reflect.DeepEqual(result.PausedPartitions, []int32{1}) {
		t.Fatalf("outage = %+v", result)
	}
}
