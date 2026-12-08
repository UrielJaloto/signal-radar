package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBuildPosts_DuplicateRatio(t *testing.T) {
	posts := BuildPosts(10_000, []string{"alpha", "beta"}, rand.New(rand.NewPCG(1, 2)))
	unique := map[string]bool{}
	matching := map[string]bool{}
	alerted := map[string]bool{}
	for _, post := range posts {
		unique[post.URL()] = true
		if post.Term == alertTerm {
			alerted[post.URL()] = true
			continue
		}
		if post.Term != "" {
			matching[post.URL()] = true
		}
	}
	if len(posts) != 10_000 || len(posts)-len(unique) != 100 || len(matching) != 500 || len(alerted) != alertedPosts {
		t.Fatalf("posts = %d, duplicates = %d, matching = %d, alerted = %d; want 10000, 100, 500, %d",
			len(posts), len(posts)-len(unique), len(matching), len(alerted), alertedPosts)
	}
}

func TestPercentile_Cases(t *testing.T) {
	samples := make([]time.Duration, 0, 100)
	for value := 100; value >= 1; value-- {
		samples = append(samples, time.Duration(value)*time.Millisecond)
	}
	cases := []struct {
		percentile float64
		want       time.Duration
	}{{50, 50 * time.Millisecond}, {95, 95 * time.Millisecond}, {99, 99 * time.Millisecond}}
	for _, current := range cases {
		if got := Percentile(samples, current.percentile); got != current.want {
			t.Errorf("p%v = %s, want %s", current.percentile, got, current.want)
		}
	}
	if Percentile(nil, 99) != 0 {
		t.Error("empty sample has a percentile")
	}
}

func TestCheckIndexed_Cases(t *testing.T) {
	expected := []string{"a", "b", "c"}
	cases := []struct {
		name    string
		indexed []string
		naming  string
	}{
		{name: "missing one", indexed: []string{"a", "b"}, naming: "missing row c"},
		{name: "extra one", indexed: []string{"a", "b", "c", "c"}, naming: "duplicated row c"},
		{name: "equal", indexed: []string{"c", "a", "b"}},
	}
	for _, current := range cases {
		err := CheckIndexed(expected, current.indexed)
		if current.naming == "" && err != nil {
			t.Errorf("%s: error = %v, want nil", current.name, err)
		}
		if current.naming != "" && (err == nil || !strings.Contains(err.Error(), current.naming)) {
			t.Errorf("%s: error = %v, want one naming %q", current.name, err, current.naming)
		}
	}
}

func TestHistogramQuantile_Interpolates(t *testing.T) {
	exposition := strings.NewReader(strings.Join([]string{
		`radar_producer_latency_seconds_bucket{topic="a",le="0.1"} 50`,
		`radar_producer_latency_seconds_bucket{topic="a",le="0.2"} 100`,
		`radar_producer_latency_seconds_bucket{topic="a",le="+Inf"} 100`,
	}, "\n"))
	if got := HistogramQuantile(0.99, ParseBuckets(exposition, "radar_producer_latency_seconds")); got < 0.19 || got > 0.2 {
		t.Fatalf("p99 = %v, want about 0.198", got)
	}
}

func TestExpectIndexed_DeliveriesFollowOnlyTheAlertWatchOfTheFirstTenant(t *testing.T) {
	posts := []Post{
		{Author: "a", RecordKey: "r1", Term: "kafka"},
		{Author: "a", RecordKey: "r2", Term: alertTerm},
		{Author: "a", RecordKey: "r3", Term: alertTerm},
		{Author: "a", RecordKey: "r4", Term: "redis"},
	}
	tenants := []*Tenant{{Terms: []string{"kafka", alertTerm}}, {Terms: []string{"kafka", "redis"}}}
	expectation := expectIndexed(tenants, posts)
	if expectation.Deliveries != 2 || len(expectation.PerTenant[0]) != 3 || len(expectation.PerTenant[1]) != 2 {
		t.Fatalf("expectation = %+v", expectation)
	}
}

func TestDeliveryBound_CoversTheHostSendRate(t *testing.T) {
	if bound := deliveryBound(3*time.Minute, 1200); bound != 23*time.Minute {
		t.Fatalf("bound = %v", bound)
	}
}

func TestWebhookReceiver_CountsOnlyExpectedRules(t *testing.T) {
	receiver := NewWebhookReceiver()
	receiver.ExpectRule("rule-1")
	for _, body := range []string{`{"rule_id":"rule-1","url":"u1"}`, `{"rule_id":"stale","url":"u2"}`} {
		recorder := httptest.NewRecorder()
		receiver.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/hook", strings.NewReader(body)))
		if recorder.Code != http.StatusNoContent {
			t.Fatalf("status = %d", recorder.Code)
		}
	}
	if err := receiver.CheckDeliveries(1); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestStampRun_GivesEveryRunItsOwnRecordKeys(t *testing.T) {
	first := StampRun([]Post{{Author: "a", RecordKey: "r1"}, {Author: "a", RecordKey: "r1"}}, "load1")
	second := StampRun([]Post{{Author: "a", RecordKey: "r1"}}, "load2")
	if first[0].URL() != first[1].URL() || first[0].URL() == second[0].URL() {
		t.Fatalf("first = %v, second = %v", first, second)
	}
}

func TestJetstreamServer_ReplaysFramesSinceTheCursor(t *testing.T) {
	server := NewJetstreamServer()
	for micros := int64(1); micros <= 3; micros++ {
		server.broadcast(sentFrame{timeMicros: micros * 10, payload: []byte{byte(micros)}})
	}
	missed := server.replaySince(20)
	if len(missed) != 2 || missed[0].timeMicros != 20 || missed[1].timeMicros != 30 {
		t.Fatalf("missed = %v", missed)
	}
	if replayed := server.replaySince(31); len(replayed) != 0 {
		t.Fatalf("replayed = %v", replayed)
	}
}

func TestParseCounter_SumsSeriesThatMatchTheLabel(t *testing.T) {
	exposition := strings.Join([]string{
		"# TYPE radar_webhook_deliveries_total counter",
		`radar_webhook_deliveries_total{status="succeeded",host="a"} 3`,
		`radar_webhook_deliveries_total{status="succeeded",host="b"} 4`,
		`radar_webhook_deliveries_total{status="failed"} 9`,
		"radar_signals_ingested_total 12",
		"radar_signals_ingested_total_extra 99",
	}, "\n")
	delivered := ParseCounter(strings.NewReader(exposition), counter{metric: "radar_webhook_deliveries_total", label: `status="succeeded"`})
	ingested := ParseCounter(strings.NewReader(exposition), counter{metric: "radar_signals_ingested_total"})
	if delivered != 7 || ingested != 12 {
		t.Fatalf("delivered = %v, ingested = %v", delivered, ingested)
	}
}

func TestParseStageEndpoints_RejectsUnknownStage(t *testing.T) {
	if _, err := ParseStageEndpoints("ingest=https://a/metrics,cache=https://b/metrics"); err == nil {
		t.Fatal("unknown stage accepted")
	}
	endpoints, err := ParseStageEndpoints(defaultStageMetrics)
	if err != nil || len(endpoints) != len(stageOrder) {
		t.Fatalf("endpoints = %v, error = %v", endpoints, err)
	}
}

func TestPreflight_ReportsAnUndeliverableHookAndUnreachableEndpoints(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusBadRequest) }))
	defer healthy.Close()
	settings := RunSettings{
		HookURL: "https://host.docker.internal:18444/hook", Jetstream: healthy.URL,
		Endpoints:    Endpoints{PublicURL: healthy.URL},
		StageMetrics: map[string]string{"match": "http://127.0.0.1:1/metrics"},
	}
	err := preflight(healthy.Client(), settings)
	if err == nil || !strings.Contains(err.Error(), "port 443 or 8443") || !strings.Contains(err.Error(), "match metrics") || strings.Contains(err.Error(), "api:") {
		t.Fatalf("error = %v", err)
	}
}

func TestStageCounts_SinceSubtractsTheBaseline(t *testing.T) {
	delta := StageCounts{"ingest": 150, "match": 7}.Since(StageCounts{"ingest": 50})
	if delta["ingest"] != 100 || delta["match"] != 7 {
		t.Fatalf("delta = %v", delta)
	}
}

func TestExpectation_RowsCountsEveryTenant(t *testing.T) {
	expectation := Expectation{PerTenant: [][]string{{"a", "b"}, {}, {"c"}}}
	if rows := expectation.Rows(); rows != 3 {
		t.Fatalf("rows = %d", rows)
	}
}

func TestStartSearchers_HoldsTheSharedRate(t *testing.T) {
	var searches atomic.Int64
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		searches.Add(1)
		_, _ = writer.Write([]byte(`{"items":[]}`))
	}))
	defer api.Close()
	run := &runner{
		settings:     RunSettings{SearchRate: 20, Endpoints: Endpoints{PublicURL: api.URL}},
		tenants:      []*Tenant{{Key: "key", Terms: []string{"term"}}},
		measurements: newMeasurements(),
	}
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	run.startSearchers(ctx).Wait()
	if count := searches.Load(); count < 15 || count > 25 {
		t.Fatalf("searches in one second = %d, want about 20", count)
	}
}

func TestStartSearchers_DisabledAtZeroRate(t *testing.T) {
	run := &runner{settings: RunSettings{SearchRate: 0}}
	run.startSearchers(context.Background()).Wait()
}

func TestJetstreamServer_BoundsTheHistoryAndKeepsTheNewestFrames(t *testing.T) {
	server := NewJetstreamServer()
	last := int64(2*historyLimit + 10)
	for micros := int64(1); micros <= last; micros++ {
		server.broadcast(sentFrame{timeMicros: micros})
	}
	if size := server.history.len(); size < historyLimit || size >= 2*historyLimit {
		t.Fatalf("history size = %d", size)
	}
	if newest := server.history.frame(server.history.len() - 1).timeMicros; newest != last {
		t.Fatalf("newest = %d, want %d", newest, last)
	}
}

func TestTenantClose_DeletesTheRuleBeforeItsWatches(t *testing.T) {
	var deleted []string
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodDelete && request.Header.Get("Authorization") == "ApiKey key" {
			deleted = append(deleted, request.URL.Path)
		}
		writer.WriteHeader(http.StatusNoContent)
	}))
	defer api.Close()
	tenant := &Tenant{Key: "key", RuleID: "r1", WatchIDs: []string{"w1", "w2"}}
	if err := tenant.close(Endpoints{PublicURL: api.URL}); err != nil {
		t.Fatal(err)
	}
	want := []string{"/v1/alert-rules/r1", "/v1/watches/w1", "/v1/watches/w2"}
	if strings.Join(deleted, ",") != strings.Join(want, ",") {
		t.Fatalf("deleted = %v", deleted)
	}
}

func TestTenantClose_ReportsARefusedDelete(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusConflict) }))
	defer api.Close()
	tenant := &Tenant{Key: "key", WatchIDs: []string{"w1"}}
	if err := tenant.close(Endpoints{PublicURL: api.URL}); err == nil {
		t.Fatal("refused delete accepted")
	}
}

func TestJetstreamServer_DropsASubscriberThatIsGone(t *testing.T) {
	server := NewJetstreamServer()
	gone := &subscriber{frames: make(chan []byte), gone: make(chan struct{})}
	keeping := &subscriber{frames: make(chan []byte, 1), gone: make(chan struct{})}
	close(gone.gone)
	server.subscribers[gone], server.subscribers[keeping] = struct{}{}, struct{}{}
	server.broadcast(sentFrame{timeMicros: 1, payload: []byte("post")})
	if _, isSubscribed := server.subscribers[gone]; isSubscribed || string(<-keeping.frames) != string(appendTextFrame(nil, []byte("post"))) {
		t.Fatalf("subscribers = %v", server.subscribers)
	}
	server.unsubscribe(gone)
}

func TestProgressWatch_FailsOnlyAfterTheBoundWithoutProgress(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	endpoints := map[string]string{"index": "x"}
	watch := newProgressWatch(time.Minute, start)
	steps := []struct {
		progress float64
		after    time.Duration
		isError  bool
	}{{10, 0, false}, {10, 59 * time.Second, false}, {11, 70 * time.Second, false}, {11, 129 * time.Second, false}, {11, 130 * time.Second, true}}
	for _, step := range steps {
		err := watch.checkProgress(endpoints, StageCounts{"index": step.progress}, step.progress, start.Add(step.after))
		if (err != nil) != step.isError || (err != nil && !errors.Is(err, ErrStageStalled)) {
			t.Fatalf("after %s: error = %v", step.after, err)
		}
	}
}

func TestProgressWatch_FailsWhenAStageStaysUnreachable(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	endpoints := map[string]string{"index": "x", "ingest": "y"}
	watch := newProgressWatch(time.Hour, start)
	for reading := 1; reading <= unreachableReadings; reading++ {
		err := watch.checkProgress(endpoints, StageCounts{"index": float64(reading)}, float64(reading), start)
		if isLast := reading == unreachableReadings; (err != nil) != isLast {
			t.Fatalf("reading %d: error = %v", reading, err)
		}
		if reading == unreachableReadings && (!errors.Is(err, ErrStageUnreachable) || !strings.Contains(err.Error(), "ingest")) {
			t.Fatalf("error = %v", err)
		}
	}
}

func TestFormatProgress_ListsMeasuredStagesInPipelineOrder(t *testing.T) {
	line := formatProgress(StageCounts{"index": 40, "ingest": 100}, 400, 61500*time.Millisecond)
	if line != "progress 1m2s ingest=100 index=40 rows_wanted=400" {
		t.Fatalf("line = %q", line)
	}
}

func TestJetstreamServer_WaitsForASubscriberThatCatchesUp(t *testing.T) {
	server := NewJetstreamServer()
	slow := &subscriber{frames: make(chan []byte), gone: make(chan struct{})}
	server.subscribers[slow] = struct{}{}
	received := make(chan []byte, 1)
	go func() { received <- <-slow.frames }()
	server.broadcast(sentFrame{timeMicros: 1, payload: []byte("post")})
	if _, isSubscribed := server.subscribers[slow]; !isSubscribed || string(<-received) != string(appendTextFrame(nil, []byte("post"))) {
		t.Fatalf("subscribers = %v", server.subscribers)
	}
}

func TestTenantJournal_KeepsTenantsUntilCleared(t *testing.T) {
	journal := tenantJournal{path: filepath.Join(t.TempDir(), "tenants.json")}
	if leftovers, err := journal.readLeftovers(); err != nil || leftovers != nil {
		t.Fatalf("empty journal = %v, %v", leftovers, err)
	}
	written := []*Tenant{{Key: "key", RuleID: "r1", WatchIDs: []string{"w1"}}}
	if err := journal.recordTenants(written); err != nil {
		t.Fatal(err)
	}
	leftovers, err := journal.readLeftovers()
	if err != nil || len(leftovers) != 1 || leftovers[0].Key != "key" || leftovers[0].RuleID != "r1" || leftovers[0].WatchIDs[0] != "w1" {
		t.Fatalf("leftovers = %+v, error = %v", leftovers, err)
	}
	if err := journal.clear(); err != nil {
		t.Fatal(err)
	}
	if err := journal.clear(); err != nil {
		t.Fatalf("second clear = %v", err)
	}
}

func TestTenantJournal_RejectsACorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tenants.json")
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := (tenantJournal{path: path}).readLeftovers(); err == nil || !strings.Contains(err.Error(), "decoding tenant journal") {
		t.Fatalf("error = %v", err)
	}
}

func BenchmarkJetstreamServer_DeliversFrames(b *testing.B) {
	server := NewJetstreamServer()
	api := httptest.NewTLSServer(server.Routes())
	defer api.Close()
	connection, err := tls.Dial("tcp", api.Listener.Addr().String(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		b.Fatal(err)
	}
	defer connection.Close()
	fmt.Fprintf(connection, "GET /subscribe HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: a2V5a2V5a2V5a2V5a2V5aw==\r\nSec-WebSocket-Version: 13\r\n\r\n")
	reader := bufio.NewReaderSize(connection, 1<<16)
	if _, err := http.ReadResponse(reader, nil); err != nil {
		b.Fatal(err)
	}
	done := make(chan int)
	go func() { done <- countFrames(reader, b.N) }()
	b.ResetTimer()
	if _, err := emit(context.Background(), api.Client(), api.URL, PostPlan{Run: "bench", Seed: [2]uint64{1, 2}, Signals: b.N, Rate: 1 << 40}); err != nil {
		b.Fatal(err)
	}
	<-done
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "frames/s")
}

func countFrames(reader *bufio.Reader, want int) int {
	header := make([]byte, 10)
	for read := 0; read < want; read++ {
		if _, err := io.ReadFull(reader, header[:2]); err != nil {
			return read
		}
		length := int(header[1] & 0x7F)
		switch length {
		case 126:
			_, _ = io.ReadFull(reader, header[2:4])
			length = int(binary.BigEndian.Uint16(header[2:4]))
		case 127:
			_, _ = io.ReadFull(reader, header[2:10])
			length = int(binary.BigEndian.Uint64(header[2:10]))
		}
		if _, err := reader.Discard(length); err != nil {
			return read
		}
	}
	return want
}

func TestExpectIndexed_CountsOneCanaryRowForEveryTenant(t *testing.T) {
	canary := BuildCanary("run", []string{"kafka", alertTerm})
	posts := []Post{{Author: "a", RecordKey: "r1", Term: "kafka"}, canary}
	tenants := []*Tenant{{Terms: []string{alertTerm}}, {Terms: []string{"redis", "kafka"}}}
	expectation := expectIndexed(tenants, posts)
	wantSecond := []string{posts[0].URL(), canary.URL()}
	if expectation.Deliveries != 1 || !slices.Equal(expectation.PerTenant[0], []string{canary.URL()}) || !slices.Equal(expectation.PerTenant[1], wantSecond) {
		t.Fatalf("expectation = %+v", expectation)
	}
	if canary.Text != "loadcanary kafka loadalert" || canary.RecordKey != "run-canary" {
		t.Fatalf("canary = %+v", canary)
	}
}

func TestEmit_PlaysThePlanOnTheServerAndSendsEveryPostOnce(t *testing.T) {
	server := NewJetstreamServer()
	jetstream := httptest.NewServer(server.Routes())
	defer jetstream.Close()
	plan := PostPlan{Run: "run", Seed: [2]uint64{1, 2}, Signals: 10*emitBatch + 7, Rate: 1_000_000}
	took, err := emit(context.Background(), jetstream.Client(), jetstream.URL, plan)
	if err != nil || took <= 0 {
		t.Fatalf("took = %v, error = %v", took, err)
	}
	want := map[string]int{}
	for _, post := range plan.Posts() {
		want[post.RecordKey]++
	}
	received := map[string]int{}
	for position := range server.history.len() {
		frame := server.history.frame(position)
		var event struct {
			Commit struct {
				RecordKey string `json:"rkey"`
			} `json:"commit"`
		}
		if err := json.Unmarshal(frame.payload, &event); err != nil {
			t.Fatal(err)
		}
		received[event.Commit.RecordKey]++
	}
	if !maps.Equal(received, want) {
		t.Fatalf("received %d keys, want %d", len(received), len(want))
	}
}

func TestPostPlan_Posts_IsTheSameOnEverySide(t *testing.T) {
	plan := PostPlan{Run: "run", Seed: [2]uint64{7, 9}, Signals: 5000, Rate: 1}
	if !slices.Equal(plan.Posts(), plan.Posts()) {
		t.Fatal("the same plan built different posts")
	}
	other := plan
	other.Seed[1]++
	if slices.Equal(plan.Posts(), other.Posts()) {
		t.Fatal("a different seed built the same posts")
	}
}

func TestEmit_RejectsARefusedOrRepeatedPlan(t *testing.T) {
	refusing := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusBadGateway) }))
	defer refusing.Close()
	plan := PostPlan{Run: "run", Seed: [2]uint64{1, 2}, Signals: emitBatch, Rate: 1_000_000}
	if _, err := emit(context.Background(), refusing.Client(), refusing.URL, plan); err == nil || !strings.Contains(err.Error(), "status 502") {
		t.Fatalf("error = %v", err)
	}
	jetstream := httptest.NewServer(NewJetstreamServer().Routes())
	defer jetstream.Close()
	if _, err := emit(context.Background(), jetstream.Client(), jetstream.URL, plan); err != nil {
		t.Fatal(err)
	}
	if _, err := emit(context.Background(), jetstream.Client(), jetstream.URL, plan); err == nil || !strings.Contains(err.Error(), "status 409") {
		t.Fatalf("error = %v", err)
	}
}

func TestAwaitWatchesActive_ResendsTheCanaryUntilEveryTenantFindsIt(t *testing.T) {
	canary := BuildCanary("run", []string{"kafka"})
	var sent atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			sent.Add(1)
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		if sent.Load() < 3 || request.Header.Get("Authorization") == "ApiKey late" && sent.Load() < 4 {
			_, _ = writer.Write([]byte(`{"items":[]}`))
			return
		}
		_ = json.NewEncoder(writer).Encode(signalPage{Items: []signalItem{{URL: canary.URL()}}})
	}))
	defer server.Close()
	run := &runner{
		settings: RunSettings{Jetstream: server.URL, Endpoints: Endpoints{PublicURL: server.URL}, DrainBound: time.Minute},
		tenants:  []*Tenant{{Key: "early"}, {Key: "late"}}, browser: server.Client(),
	}
	if err := run.awaitWatchesActive(context.Background(), canary); err != nil || sent.Load() != 4 {
		t.Fatalf("error = %v, canary sent %d times, want 4", err, sent.Load())
	}
}

func TestAwaitWatchesActive_FailsWhenTheCanaryNeverArrives(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = writer.Write([]byte(`{"items":[]}`))
	}))
	defer server.Close()
	run := &runner{
		settings: RunSettings{Jetstream: server.URL, Endpoints: Endpoints{PublicURL: server.URL}, DrainBound: 600 * time.Millisecond},
		tenants:  []*Tenant{{Key: "key"}}, browser: server.Client(),
	}
	if err := run.awaitWatchesActive(context.Background(), BuildCanary("run", nil)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v", err)
	}
}

func TestTenantIndexedURLs_CountsASignalFoundByTwoTermsOnceAndKeepsADuplicateOfOneTerm(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		items := map[string][]signalItem{
			"kafka": {{URL: "shared"}, {URL: "repeated"}, {URL: "repeated"}},
			"redis": {{URL: "shared"}, {URL: "redis-only"}},
		}[request.URL.Query().Get("q")]
		_ = json.NewEncoder(writer).Encode(signalPage{Items: items})
	}))
	defer api.Close()
	tenant := &Tenant{Key: "key", Terms: []string{"kafka", "redis"}}
	urls, err := tenant.indexedURLs(api.Client(), Endpoints{PublicURL: api.URL})
	slices.Sort(urls)
	if err != nil || !slices.Equal(urls, []string{"redis-only", "repeated", "repeated", "shared"}) {
		t.Fatalf("urls = %v, error = %v", urls, err)
	}
}

func TestAppendFrame_WritesAJetstreamCommitEvent(t *testing.T) {
	now := time.Date(2026, 11, 29, 1, 2, 3, 456789000, time.UTC)
	post := Post{Author: "abc", RecordKey: "run-7", Text: "say \"hi\"\né <go>"}
	var event struct {
		DID    string `json:"did"`
		TimeUS int64  `json:"time_us"`
		Kind   string `json:"kind"`
		Commit struct {
			Operation  string `json:"operation"`
			Collection string `json:"collection"`
			RecordKey  string `json:"rkey"`
			Record     struct {
				Text      string   `json:"text"`
				Languages []string `json:"langs"`
				CreatedAt string   `json:"createdAt"`
			} `json:"record"`
		} `json:"commit"`
	}
	frame, err := appendFrame([]byte("prefix"), post, now)
	if err != nil {
		t.Fatalf("frame: %v", err)
	}
	if err := json.Unmarshal(frame[len("prefix"):], &event); err != nil {
		t.Fatalf("frame %s: %v", frame, err)
	}
	record := event.Commit.Record
	if event.DID != "did:plc:abc" || event.TimeUS != now.UnixMicro() || event.Kind != "commit" || event.Commit.Operation != "create" ||
		event.Commit.Collection != "app.bsky.feed.post" || event.Commit.RecordKey != "run-7" || record.Text != post.Text ||
		!slices.Equal(record.Languages, []string{"en"}) || record.CreatedAt != "2026-11-29T01:02:03.456789Z" {
		t.Fatalf("event = %+v", event)
	}
}

func TestWithProfiling_ServesProfilesBesideTheRoutes(t *testing.T) {
	handler := withProfiling(NewJetstreamServer().Routes())
	for target, want := range map[string]int{"/debug/pprof/": http.StatusOK, "/plans/missing": http.StatusNotFound} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, target, nil))
		if recorder.Code != want {
			t.Fatalf("%s = %d, want %d", target, recorder.Code, want)
		}
	}
}

func TestAppendFramedPost_MatchesAFramedEncoding(t *testing.T) {
	now := time.UnixMicro(1_700_000_000_000_000)
	for _, text := range []string{"hi", strings.Repeat("long post ", 40)} {
		post := Post{Author: "author", RecordKey: "key", Text: text}
		framed, start, err := appendFramedPost([]byte("prefix"), post, now)
		payload, payloadErr := appendFrame(nil, post, now)
		if err != nil || payloadErr != nil {
			t.Fatalf("text %q: errors = %v, %v", text, err, payloadErr)
		}
		want := append([]byte("prefix"), appendTextFrame(nil, payload)...)
		if !bytes.Equal(framed, want) || !bytes.Equal(framed[start:], payload) {
			t.Fatalf("text %q: framed = %q, want %q", text, framed, want)
		}
	}
}

func TestAppendFramedPost_RejectsInvalidText(t *testing.T) {
	post := Post{Author: "author", RecordKey: "key", Text: invalidText}
	if _, _, err := appendFramedPost(nil, post, time.UnixMicro(0)); err == nil {
		t.Fatal("invalid UTF-8 framed")
	}
}

func TestPlayPlan_ReportsAFailedBroadcast(t *testing.T) {
	server := &JetstreamServer{}
	played := &playedPlan{}
	server.playPosts([]Post{{Author: "author", RecordKey: "key", Text: invalidText}}, 1_000_000, played)
	progress := played.snapshot()
	if !progress.IsDone || progress.Emitted != 0 || progress.Failure == "" {
		t.Fatalf("progress = %+v", progress)
	}
}

var invalidText = "bad " + string([]byte{0xff}) + " text"
