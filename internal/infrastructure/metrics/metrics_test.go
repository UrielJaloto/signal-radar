package metrics

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

var errStore = errors.New("store failed")

type stageDoubles struct {
	err error
}

func (d stageDoubles) PublishRaw(context.Context, ingestion.RawSignal) error {
	return d.err
}

func (d stageDoubles) Classify(context.Context, enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
	return enrichment.ClassificationResponse{}, d.err
}

func (d stageDoubles) SendWebhook(context.Context, alerting.WebhookRequest) error {
	return d.err
}

func (d stageDoubles) InsertSignals(_ context.Context, signals []indexing.StoredSignal) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	return len(signals), nil
}

func (d stageDoubles) SearchSignals(context.Context, indexing.SearchQuery) ([]indexing.StoredSignal, error) {
	return nil, nil
}

func (d stageDoubles) SummarizeSignals(context.Context, indexing.SummaryQuery) (indexing.Summary, error) {
	return indexing.Summary{}, nil
}

func (d stageDoubles) WithdrawSignals(context.Context, []string) (int, error) {
	return 0, d.err
}

func (d stageDoubles) UpdateStatus(context.Context, indexing.StatusChange) (bool, error) {
	return false, d.err
}

func (d stageDoubles) DeleteOlderThan(context.Context, time.Time, int) (int, error) {
	return 0, nil
}

func (d stageDoubles) WriteBatch(context.Context, archiving.ObjectBatch) error {
	return d.err
}

func (d stageDoubles) PublishMatched(context.Context, []matching.MatchedSignal) error {
	return d.err
}

func (d stageDoubles) PublishSpike(context.Context, trending.Spike) error {
	return d.err
}

func TestHTTPRecorder_WrapRoute_Records(t *testing.T) {
	recorder := NewHTTPRecorder(prometheus.NewRegistry())
	handler := recorder.WrapRoute("/v1/watches/{id}", http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusOK) }))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/watches/w1", nil))
	if count := testutil.ToFloat64(recorder.requests.WithLabelValues("/v1/watches/{id}", "get", "200")); count != 1 {
		t.Fatalf("count = %v, want 1", count)
	}
	if count := testutil.CollectAndCount(recorder.duration); count != 1 {
		t.Fatalf("duration series = %d, want 1", count)
	}
}

func TestIngestRecorder_CountDropped(t *testing.T) {
	recorder := NewIngestRecorder(prometheus.NewRegistry())
	recorder.CountDropped("feed", "empty")
	recorder.CountDropped("feed", "empty")
	if count := testutil.ToFloat64(recorder.dropped.WithLabelValues("feed", "empty")); count != 2 {
		t.Fatalf("count = %v, want 2", count)
	}
}

func TestIngestRecorder_RecordPollFailure(t *testing.T) {
	recorder := NewIngestRecorder(prometheus.NewRegistry())
	recorder.RecordPollFailure("feed")
	recorder.ObserveProducerLatency("signals.raw", time.Second)
	if count := testutil.ToFloat64(recorder.pollFailures.WithLabelValues("feed")); count != 1 || testutil.CollectAndCount(recorder.producerLatency) != 1 {
		t.Fatalf("count = %v", count)
	}
}

func TestConsumerRecorder_RecordLag(t *testing.T) {
	recorder := NewConsumerRecorder(prometheus.NewRegistry())
	recorder.RecordLag("signals.raw", 2, 5)
	if lag := testutil.ToFloat64(recorder.lag.WithLabelValues("signals.raw", "2")); lag != 5 {
		t.Fatalf("lag = %v, want 5", lag)
	}
}

func TestConsumerRecorder_Counters(t *testing.T) {
	recorder := NewConsumerRecorder(prometheus.NewRegistry())
	recorder.RecordSkipped("signals.raw", "unsupported_version")
	recorder.ObserveBatchDuration("signals.raw", time.Second)
	recorder.CountPause("signals.matched", "dependency_unavailable")
	recorder.CountDeadLettered()
	recorder.CountMatched(3)
	recorder.SetWatchesLoaded(7)
	values := []float64{
		testutil.ToFloat64(recorder.skipped.WithLabelValues("signals.raw", "unsupported_version")),
		testutil.ToFloat64(recorder.pauses.WithLabelValues("signals.matched", "dependency_unavailable")),
		testutil.ToFloat64(recorder.deadLettered), testutil.ToFloat64(recorder.matched), testutil.ToFloat64(recorder.watchesLoaded),
	}
	if values[0] != 1 || values[1] != 1 || values[2] != 1 || values[3] != 3 || values[4] != 7 || testutil.CollectAndCount(recorder.batchDuration) != 1 {
		t.Fatalf("values = %v", values)
	}
}

func TestClassifierRecorder_RecordBreakerState(t *testing.T) {
	recorder := NewClassifierRecorder(prometheus.NewRegistry())
	recorder.RecordBreakerState("open")
	recorder.CountEnriched("cached")
	if state := testutil.ToFloat64(recorder.breakerState); state != 2 || testutil.ToFloat64(recorder.enriched.WithLabelValues("cached")) != 1 {
		t.Fatalf("state = %v", state)
	}
}

func TestEdgeRecorder_CountAuthFailure(t *testing.T) {
	recorder := NewEdgeRecorder(prometheus.NewRegistry())
	recorder.CountAuthFailure(http.StatusUnauthorized)
	recorder.CountRateLimiterFallback()
	recorder.AddWebSocketConnections(2)
	recorder.AddWebSocketConnections(-1)
	if count := testutil.ToFloat64(recorder.authenticationFailures.WithLabelValues("401")); count != 1 || testutil.ToFloat64(recorder.fallbacks) != 1 || testutil.ToFloat64(recorder.websockets) != 1 {
		t.Fatalf("count = %v", count)
	}
}

func TestDeliveryRecorder_CountBlocked(t *testing.T) {
	recorder := NewDeliveryRecorder(prometheus.NewRegistry())
	recorder.CountBlocked("private_address")
	if count := testutil.ToFloat64(recorder.blocked.WithLabelValues("private_address")); count != 1 {
		t.Fatalf("count = %v, want 1", count)
	}
}

func TestIngestRecorder_CountsIngestedAndObservesLatency(t *testing.T) {
	recorder := NewIngestRecorder(prometheus.NewRegistry())
	recorder.CountIngested("feed")
	recorder.ObserveProducerLatency("signals.raw", time.Millisecond)
	if count := testutil.ToFloat64(recorder.ingested.WithLabelValues("feed")); count != 1 {
		t.Fatalf("count = %v, want 1", count)
	}
	if series := testutil.CollectAndCount(recorder.producerLatency); series != 1 {
		t.Fatalf("latency series = %d, want 1", series)
	}
}

func TestTimingClassifier_Records(t *testing.T) {
	recorder := NewClassifierRecorder(prometheus.NewRegistry())
	_, _ = NewTimingClassifier(stageDoubles{}, recorder).Classify(context.Background(), enrichment.ClassificationRequest{})
	if count := testutil.CollectAndCount(recorder.duration); count != 1 {
		t.Fatalf("series = %d, want 1", count)
	}
}

type openBreakerClassifier struct{ stageDoubles }

func (openBreakerClassifier) BreakerState() string {
	return "open"
}

func TestTimingClassifier_RecordsBreakerState(t *testing.T) {
	recorder := NewClassifierRecorder(prometheus.NewRegistry())
	_, _ = NewTimingClassifier(openBreakerClassifier{}, recorder).Classify(context.Background(), enrichment.ClassificationRequest{})
	if state := testutil.ToFloat64(recorder.breakerState.WithLabelValues()); state != 2 {
		t.Fatalf("breaker state = %v, want 2", state)
	}
}

func TestCountingWebhookSender_Cases(t *testing.T) {
	recorder := NewDeliveryRecorder(prometheus.NewRegistry())
	_ = NewCountingWebhookSender(stageDoubles{}, recorder).SendWebhook(context.Background(), alerting.WebhookRequest{})
	err := NewCountingWebhookSender(stageDoubles{err: errStore}, recorder).SendWebhook(context.Background(), alerting.WebhookRequest{})
	succeeded, failed := testutil.ToFloat64(recorder.deliveries.WithLabelValues(statusSucceeded)), testutil.ToFloat64(recorder.deliveries.WithLabelValues(statusFailed))
	if !errors.Is(err, errStore) || succeeded != 1 || failed != 1 {
		t.Fatalf("succeeded = %v, failed = %v, error = %v", succeeded, failed, err)
	}
}

func TestCountingSignalRepository_Cases(t *testing.T) {
	recorder := NewConsumerRecorder(prometheus.NewRegistry())
	signals := make([]indexing.StoredSignal, 3)
	inserted, err := NewCountingSignalRepository(stageDoubles{}, recorder).InsertSignals(context.Background(), signals)
	if err != nil || inserted != 3 {
		t.Fatalf("inserted = %d, error = %v", inserted, err)
	}
	if _, err := NewCountingSignalRepository(stageDoubles{err: errStore}, recorder).InsertSignals(context.Background(), signals); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
	if count := testutil.ToFloat64(recorder.indexed); count != 3 {
		t.Fatalf("count = %v, want 3", count)
	}
}

func TestCountingObjectWriter_Cases(t *testing.T) {
	recorder := NewDeliveryRecorder(prometheus.NewRegistry())
	batch := archiving.ObjectBatch{Records: make([]archiving.ArchivedRecord, 100)}
	_ = NewCountingObjectWriter(stageDoubles{}, recorder).WriteBatch(context.Background(), batch)
	if err := NewCountingObjectWriter(stageDoubles{err: errStore}, recorder).WriteBatch(context.Background(), batch); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
	if objects, records := testutil.ToFloat64(recorder.archiveObjects), testutil.ToFloat64(recorder.archiveRecords); objects != 1 || records != 100 {
		t.Fatalf("objects = %v, records = %v", objects, records)
	}
}

func TestCountingSpikePublisher_Cases(t *testing.T) {
	recorder := NewConsumerRecorder(prometheus.NewRegistry())
	_ = NewCountingSpikePublisher(stageDoubles{}, recorder).PublishSpike(context.Background(), trending.Spike{})
	if err := NewCountingSpikePublisher(stageDoubles{err: errStore}, recorder).PublishSpike(context.Background(), trending.Spike{}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
	if count := testutil.ToFloat64(recorder.spikes); count != 1 {
		t.Fatalf("count = %v, want 1", count)
	}
}

func TestCountingMatchedPublisher_Cases(t *testing.T) {
	recorder := NewConsumerRecorder(prometheus.NewRegistry())
	matched := []matching.MatchedSignal{{}, {}}
	if err := NewCountingMatchedPublisher(stageDoubles{}, recorder).PublishMatched(context.Background(), matched); err != nil {
		t.Fatalf("error = %v", err)
	}
	if err := NewCountingMatchedPublisher(stageDoubles{err: errStore}, recorder).PublishMatched(context.Background(), matched); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
	if count := testutil.ToFloat64(recorder.matched); count != 2 {
		t.Fatalf("count = %v, want 2", count)
	}
}

type scriptedEnricher struct {
	outcome enrichment.Outcome
	err     error
}

func (e scriptedEnricher) Enrich(context.Context, enrichment.MatchedSignal) (enrichment.Outcome, error) {
	return e.outcome, e.err
}

func TestCountingEnricher_Enrich_CountsEachOutcome(t *testing.T) {
	registry := prometheus.NewRegistry()
	classifier, consumer := NewClassifierRecorder(registry), NewConsumerRecorder(registry)
	for _, outcome := range []enrichment.Outcome{enrichment.OutcomeEnriched, enrichment.OutcomeEnriched, enrichment.OutcomeCached, enrichment.OutcomeDeadLettered} {
		got, err := NewCountingEnricher(scriptedEnricher{outcome: outcome}, classifier, consumer).Enrich(context.Background(), enrichment.MatchedSignal{})
		if err != nil || got != outcome {
			t.Fatalf("outcome = %q, error = %v, want %q", got, err, outcome)
		}
	}
	counts := []float64{
		testutil.ToFloat64(classifier.enriched.WithLabelValues("enriched")), testutil.ToFloat64(classifier.enriched.WithLabelValues("cached")),
		testutil.ToFloat64(classifier.enriched.WithLabelValues("dead_lettered")), testutil.ToFloat64(consumer.deadLettered),
	}
	if counts[0] != 2 || counts[1] != 1 || counts[2] != 1 || counts[3] != 1 {
		t.Fatalf("enriched, cached, dead lettered, dead letter counter = %v, want [2 1 1 1]", counts)
	}
}

func TestCountingEnricher_Enrich_WithError_CountsNothing(t *testing.T) {
	registry := prometheus.NewRegistry()
	classifier, consumer := NewClassifierRecorder(registry), NewConsumerRecorder(registry)
	enricher := NewCountingEnricher(scriptedEnricher{outcome: enrichment.OutcomeDeadLettered, err: errStore}, classifier, consumer)
	if _, err := enricher.Enrich(context.Background(), enrichment.MatchedSignal{}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
	if enriched, deadLettered := testutil.CollectAndCount(classifier.enriched), testutil.CollectAndCount(consumer.deadLettered); enriched != 0 || deadLettered != 0 {
		t.Fatalf("enriched series = %d, dead lettered series = %d, want none", enriched, deadLettered)
	}
}

type fixedWatchStore struct{ current []watch.Watch }

func (s fixedWatchStore) ApplyWatches([]watch.Watch, []matching.WatchKey) []watch.Watch {
	return s.current
}
func (s fixedWatchStore) ReplaceMatcher(match.Matcher) {}
func (s fixedWatchStore) Matcher() match.Matcher       { return match.Matcher{} }

func TestCountingWatchStore_ApplyWatches_SetsLoadedCount(t *testing.T) {
	recorder := NewConsumerRecorder(prometheus.NewRegistry())
	current := make([]watch.Watch, 4)
	got := NewCountingWatchStore(fixedWatchStore{current: current}, recorder).ApplyWatches(nil, nil)
	if len(got) != 4 || testutil.ToFloat64(recorder.watchesLoaded) != 4 {
		t.Fatalf("returned %d watches, gauge = %v, want 4", len(got), testutil.ToFloat64(recorder.watchesLoaded))
	}
	NewCountingWatchStore(fixedWatchStore{}, recorder).ApplyWatches(nil, nil)
	if loaded := testutil.ToFloat64(recorder.watchesLoaded); loaded != 0 {
		t.Fatalf("gauge after every watch removed = %v, want 0", loaded)
	}
}

func TestBuildHandler_ExposesMetrics(t *testing.T) {
	registry := NewRegistry()
	recorder := NewHTTPRecorder(registry)
	recorder.WrapRoute("/healthz", http.NotFoundHandler()).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))
	response := httptest.NewRecorder()
	BuildHandler(registry).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, _ := io.ReadAll(response.Body)
	if !strings.Contains(string(body), "radar_http_requests_total") || !strings.Contains(string(body), "go_goroutines") {
		t.Fatalf("body does not expose the expected series")
	}
}
