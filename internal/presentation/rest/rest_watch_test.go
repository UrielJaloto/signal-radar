package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
)

type fakeCatalog struct {
	created  catalog.CreateWatchInput
	updated  catalog.UpdateWatchInput
	listed   catalog.PageInput
	output   catalog.WatchOutput
	page     catalog.WatchPage
	failure  error
	deleted  string
	searched string
}

func (c *fakeCatalog) CreateWatch(_ context.Context, _ actor.Actor, input catalog.CreateWatchInput) (catalog.WatchOutput, error) {
	c.created = input
	return c.output, c.failure
}

func (c *fakeCatalog) UpdateWatch(_ context.Context, _ actor.Actor, input catalog.UpdateWatchInput) (catalog.WatchOutput, error) {
	c.updated = input
	return c.output, c.failure
}

func (c *fakeCatalog) DeleteWatch(_ context.Context, _ actor.Actor, watchID string) error {
	c.deleted = watchID
	return c.failure
}

func (c *fakeCatalog) FindWatch(_ context.Context, _ actor.Actor, watchID string) (catalog.WatchOutput, error) {
	c.searched = watchID
	return c.output, c.failure
}

func (c *fakeCatalog) ListWatches(_ context.Context, _ actor.Actor, input catalog.PageInput) (catalog.WatchPage, error) {
	c.listed = input
	return c.page, c.failure
}

func resourceRequest(t *testing.T, method, target, body string) *http.Request {
	t.Helper()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	return withActor(request, userActor(t))
}

func withPathValue(request *http.Request, name, value string) *http.Request {
	request.SetPathValue(name, value)
	return request
}

var sampleWatch = catalog.WatchOutput{ID: "w-1", Name: "Go", Query: "golang", Sources: []string{"bluesky"}, Languages: []string{"en"}, IsEnabled: true, CreatedAt: testInstant, UpdatedAt: testInstant}

func TestWatchHandler_CreateWatch_Cases(t *testing.T) {
	watches := &fakeCatalog{output: sampleWatch}
	handler := NewWatchHandler(watches)
	response := serve(http.HandlerFunc(handler.CreateWatch), resourceRequest(t, http.MethodPost, "/v1/watches", `{"name":"Go","query":"golang"}`))
	if response.Code != http.StatusCreated || response.Header().Get("Location") != "/v1/watches/w-1" || !watches.created.IsEnabled || watches.created.Query != "golang" {
		t.Fatalf("response = %d %v, input = %+v", response.Code, response.Header(), watches.created)
	}
	watches.failure = catalog.ErrWatchLimitReached
	if response := serve(http.HandlerFunc(handler.CreateWatch), resourceRequest(t, http.MethodPost, "/v1/watches", `{"name":"Go","query":"golang","is_enabled":false}`)); response.Code != http.StatusUnprocessableEntity || watches.created.IsEnabled {
		t.Fatalf("limit reached = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.CreateWatch), resourceRequest(t, http.MethodPost, "/v1/watches", `{"name":`)); response.Code != http.StatusBadRequest {
		t.Fatalf("invalid json = %d", response.Code)
	}
}

func TestWatchHandler_ListWatches_Pagination(t *testing.T) {
	watches := &fakeCatalog{page: catalog.WatchPage{Watches: []catalog.WatchOutput{sampleWatch}, NextCursor: "next"}}
	handler := http.HandlerFunc(NewWatchHandler(watches).ListWatches)
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/watches?limit=0", "")); response.Code != http.StatusOK || watches.listed.Limit != 0 {
		t.Fatalf("limit=0 = %d, input = %+v", response.Code, watches.listed)
	}
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/watches?limit=abc", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("limit=abc = %d", response.Code)
	}
	response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/watches?cursor=c1&limit=10", ""))
	var body listResponse[watchResponse]
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || len(body.Items) != 1 || body.NextCursor != "next" || watches.listed != (catalog.PageInput{Cursor: "c1", Limit: 10}) {
		t.Fatalf("body = %s, input = %+v", response.Body.String(), watches.listed)
	}
	watches.failure = errInvalidLimitFromService
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/watches?limit=101", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("limit=101 = %d", response.Code)
	}
}

func TestWatchHandler_FindWatch_OtherTenant(t *testing.T) {
	watches := &fakeCatalog{output: sampleWatch}
	handler := http.HandlerFunc(NewWatchHandler(watches).FindWatch)
	if response := serve(handler, withPathValue(resourceRequest(t, http.MethodGet, "/v1/watches/w-1", ""), "id", "w-1")); response.Code != http.StatusOK || watches.searched != "w-1" {
		t.Fatalf("found = %d", response.Code)
	}
	watches.failure = catalog.ErrWatchNotFound
	if response := serve(handler, withPathValue(resourceRequest(t, http.MethodGet, "/v1/watches/w-9", ""), "id", "w-9")); response.Code != http.StatusNotFound {
		t.Fatalf("other tenant = %d", response.Code)
	}
}

func TestWatchHandler_UpdateAndDelete(t *testing.T) {
	watches := &fakeCatalog{output: sampleWatch}
	handler := NewWatchHandler(watches)
	response := serve(http.HandlerFunc(handler.UpdateWatch), withPathValue(resourceRequest(t, http.MethodPatch, "/v1/watches/w-1", `{"name":"Rust"}`), "id", "w-1"))
	if response.Code != http.StatusOK || watches.updated.ID != "w-1" || *watches.updated.Name != "Rust" || watches.updated.Query != nil {
		t.Fatalf("update = %d, input = %+v", response.Code, watches.updated)
	}
	if response := serve(http.HandlerFunc(handler.UpdateWatch), resourceRequest(t, http.MethodPatch, "/v1/watches/w-1", `[]`)); response.Code != http.StatusBadRequest {
		t.Fatalf("bad update body = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.DeleteWatch), withPathValue(resourceRequest(t, http.MethodDelete, "/v1/watches/w-1", ""), "id", "w-1")); response.Code != http.StatusNoContent || watches.deleted != "w-1" {
		t.Fatalf("delete = %d", response.Code)
	}
	watches.failure = catalog.ErrForbidden
	if response := serve(http.HandlerFunc(handler.UpdateWatch), resourceRequest(t, http.MethodPatch, "/v1/watches/w-1", `{}`)); response.Code != http.StatusForbidden {
		t.Fatalf("forbidden update = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.DeleteWatch), resourceRequest(t, http.MethodDelete, "/v1/watches/w-1", "")); response.Code != http.StatusForbidden {
		t.Fatalf("forbidden delete = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.ListWatches), resourceRequest(t, http.MethodGet, "/v1/watches", "")); response.Code != http.StatusForbidden {
		t.Fatalf("forbidden list = %d", response.Code)
	}
}

func TestToWatchResponse_Fields(t *testing.T) {
	encoded, _ := json.Marshal(toWatchResponse(sampleWatch))
	var fields map[string]any
	_ = json.Unmarshal(encoded, &fields)
	want := map[string]any{
		"id": "w-1", "name": "Go", "query": "golang", "sources": []any{"bluesky"}, "languages": []any{"en"}, "is_enabled": true,
		"created_at": testInstant.Format(time.RFC3339), "updated_at": testInstant.Format(time.RFC3339),
	}
	if !reflect.DeepEqual(fields, want) {
		t.Fatalf("fields = %v", fields)
	}
	if empty := toWatchResponse(catalog.WatchOutput{}); empty.Sources == nil || empty.Languages == nil {
		t.Fatal("nil lists not replaced by empty lists")
	}
}
