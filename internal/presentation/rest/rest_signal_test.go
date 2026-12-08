package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

var errInvalidLimitFromService = fmt.Errorf("listing: %w", page.ErrInvalidLimit)

type fakeInsight struct {
	searched   insight.SearchInput
	summarized insight.SummaryInput
	trended    insight.TrendInput
	delivered  insight.DeliveryListInput
	changed    insight.StatusInput
	failure    error
}

func (f *fakeInsight) ChangeStatus(_ context.Context, _ actor.Actor, input insight.StatusInput) error {
	f.changed = input
	return f.failure
}

func (f *fakeInsight) Search(_ context.Context, _ actor.Actor, input insight.SearchInput) (insight.SearchPage, error) {
	f.searched = input
	views := []insight.SignalView{{ID: "s-1", PublishedAt: testInstant}, {ID: "s-2", Status: "new", Attributes: map[string]string{"title": "Go"}}}
	return insight.SearchPage{Signals: views, NextCursor: "n"}, f.failure
}

func (f *fakeInsight) Summarize(_ context.Context, _ actor.Actor, input insight.SummaryInput) (insight.SummaryResult, error) {
	f.summarized = input
	return insight.SummaryResult{BySentiment: map[string]int64{"positive": 1}, TopTopics: []insight.TopicCount{{Topic: "go", Count: 2}}}, f.failure
}

func (f *fakeInsight) ReadTrend(_ context.Context, _ actor.Actor, input insight.TrendInput) ([]insight.PointOutput, error) {
	f.trended = input
	return []insight.PointOutput{{Start: testInstant, Count: 3}}, f.failure
}

func (f *fakeInsight) ListDeliveries(_ context.Context, _ actor.Actor, input insight.DeliveryListInput) (insight.DeliveryListPage, error) {
	f.delivered = input
	return insight.DeliveryListPage{Deliveries: []insight.DeliveryView{{ID: "d-1", Status: "succeeded", DeliveredAt: testInstant}, {ID: "d-2", Status: "pending"}}}, f.failure
}

func TestSignalHandler_Search_QueryParameters(t *testing.T) {
	signals := &fakeInsight{}
	handler := http.HandlerFunc(NewSignalHandler(signals).SearchSignals)
	target := "/v1/signals?q=golang&watch_id=w-1&source=bluesky&topic=go&sentiment=positive&is_job_posting=true&from=2026-03-01T00:00:00Z&to=2026-03-14T00:00:00Z&cursor=c1&limit=5"
	response := serve(handler, resourceRequest(t, http.MethodGet, target, ""))
	want := insight.SearchInput{
		Query: "golang", Filters: insight.SignalFilters{WatchID: "w-1", Source: "bluesky", Topic: "go", Sentiment: "positive", IsJobPostingOnly: true},
		From: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 3, 14, 0, 0, 0, 0, time.UTC), Cursor: "c1", Limit: 5,
	}
	if response.Code != http.StatusOK || !reflect.DeepEqual(signals.searched, want) {
		t.Fatalf("response = %d, input = %+v", response.Code, signals.searched)
	}
	for _, bad := range []string{"/v1/signals?from=yesterday", "/v1/signals?is_job_posting=maybe", "/v1/signals?limit=x"} {
		if response := serve(handler, resourceRequest(t, http.MethodGet, bad, "")); response.Code != http.StatusBadRequest {
			t.Fatalf("%s = %d", bad, response.Code)
		}
	}
	signals.failure = insight.ErrInvalidPeriod
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/signals", "")); response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("service failure = %d", response.Code)
	}
}

func TestSignalHandler_SummaryTrendDeliveries(t *testing.T) {
	signals := &fakeInsight{}
	handler := NewSignalHandler(signals)
	response := serve(http.HandlerFunc(handler.SummarizeSignals), resourceRequest(t, http.MethodGet, "/v1/signals/summary?watch_id=w-1", ""))
	var summary summaryResponse
	_ = json.Unmarshal(response.Body.Bytes(), &summary)
	if response.Code != http.StatusOK || signals.summarized.WatchID != "w-1" || summary.BySource == nil || summary.BySentiment["positive"] != 1 || summary.TopTopics[0].Topic != "go" {
		t.Fatalf("summary = %d %s", response.Code, response.Body.String())
	}
	response = serve(http.HandlerFunc(handler.ReadTrend), withPathValue(resourceRequest(t, http.MethodGet, "/v1/watches/w-1/trend?window=6h", ""), "id", "w-1"))
	if response.Code != http.StatusOK || signals.trended != (insight.TrendInput{WatchID: "w-1", Window: "6h"}) {
		t.Fatalf("trend = %d, input = %+v", response.Code, signals.trended)
	}
	response = serve(http.HandlerFunc(handler.ListDeliveries), withPathValue(resourceRequest(t, http.MethodGet, "/v1/alert-rules/r-1/deliveries?limit=3", ""), "id", "r-1"))
	var deliveries listResponse[deliveryResponse]
	_ = json.Unmarshal(response.Body.Bytes(), &deliveries)
	if response.Code != http.StatusOK || signals.delivered.RuleID != "r-1" || deliveries.Items[0].DeliveredAt == nil || deliveries.Items[1].DeliveredAt != nil {
		t.Fatalf("deliveries = %d %s", response.Code, response.Body.String())
	}
	if response := serve(http.HandlerFunc(handler.SummarizeSignals), resourceRequest(t, http.MethodGet, "/v1/signals/summary?to=never", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("bad summary period = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.ListDeliveries), resourceRequest(t, http.MethodGet, "/v1/alert-rules/r-1/deliveries?limit=x", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("bad deliveries limit = %d", response.Code)
	}
	signals.failure = insight.ErrWatchNotFound
	for _, call := range []http.HandlerFunc{handler.SummarizeSignals, handler.ReadTrend, handler.ListDeliveries} {
		if response := serve(call, resourceRequest(t, http.MethodGet, "/v1/x", "")); response.Code != http.StatusNotFound {
			t.Fatalf("service failure = %d", response.Code)
		}
	}
}

func TestSignalHandler_ChangeStatus_Cases(t *testing.T) {
	signals := &fakeInsight{}
	handler := http.HandlerFunc(NewSignalHandler(signals).ChangeStatus)
	request := withPathValue(resourceRequest(t, http.MethodPatch, "/v1/signals/fp-1", `{"status":"done"}`), "fingerprint", "fp-1")
	if response := serve(handler, request); response.Code != http.StatusNoContent || signals.changed != (insight.StatusInput{Fingerprint: "fp-1", Status: "done"}) {
		t.Fatalf("response = %d, input = %+v", response.Code, signals.changed)
	}
	if response := serve(handler, resourceRequest(t, http.MethodPatch, "/v1/signals/fp-1", `{"state":"done"}`)); response.Code != http.StatusBadRequest {
		t.Fatalf("unknown field = %d", response.Code)
	}
	cases := map[error]int{insight.ErrInvalidStatus: http.StatusUnprocessableEntity, insight.ErrSignalNotFound: http.StatusNotFound, insight.ErrForbidden: http.StatusForbidden}
	for failure, want := range cases {
		signals.failure = failure
		if response := serve(handler, resourceRequest(t, http.MethodPatch, "/v1/signals/fp-1", `{"status":"done"}`)); response.Code != want {
			t.Fatalf("%v = %d, want %d", failure, response.Code, want)
		}
	}
}

func TestSignalResponse_EncodesGroupedFieldsAtTheTopLevel(t *testing.T) {
	encoded, err := json.Marshal(signalResponse{
		ID:                     "s-1",
		classificationResponse: classificationResponse{Sentiment: "positive", Topics: []string{"go"}, IsJobPosting: true},
		originsResponse:        originsResponse{URLs: []string{"https://example.com/1"}, Sources: []string{"bluesky"}},
	})
	var fields map[string]any
	if err != nil || json.Unmarshal(encoded, &fields) != nil {
		t.Fatalf("encoded = %s, error = %v", encoded, err)
	}
	want := map[string]any{"sentiment": "positive", "is_job_posting": true, "topics": []any{"go"}, "urls": []any{"https://example.com/1"}, "sources": []any{"bluesky"}}
	for name, value := range want {
		if !reflect.DeepEqual(fields[name], value) {
			t.Fatalf("%s = %v, want %v in %s", name, fields[name], value, encoded)
		}
	}
}
