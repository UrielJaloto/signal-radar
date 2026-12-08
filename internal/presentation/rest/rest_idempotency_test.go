package rest

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

const rulesPattern = "POST /v1/alert-rules"

func idempotentRequest(t *testing.T, key, body string) *http.Request {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/v1/alert-rules", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(idempotencyKeyHeader, key)
	return withActor(request, userActor(t))
}

func TestEncodeSnapshot_RoundTrip(t *testing.T) {
	recorder := newResponseRecorder()
	recorder.Header().Set("Location", "/v1/watches/1")
	recorder.WriteHeader(http.StatusCreated)
	_, _ = recorder.Write([]byte(`{"id":"1","secret":"s"}`))
	encoded, err := encodeSnapshot(recorder)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	snapshot, err := decodeSnapshot(encoded)
	if err != nil || snapshot.Status != http.StatusCreated || snapshot.Location != "/v1/watches/1" || string(snapshot.Body) != `{"id":"1"}` {
		t.Fatalf("snapshot = %+v, error = %v", snapshot, err)
	}
	if _, err := decodeSnapshot([]byte("not json")); err == nil {
		t.Fatal("broken snapshot decoded")
	}
	if cleaned, err := removeSecretFields([]byte("[1,2]")); err != nil || string(cleaned) != "[1,2]" {
		t.Fatalf("non-object body = %s, error = %v", cleaned, err)
	}
}

func TestReplayIdempotent_Replay(t *testing.T) {
	rig := newTestRig()
	route := &capturedRequest{}
	created := route.handler(http.StatusCreated, `{"id":"r-1"}`)
	handler := rig.router.replayIdempotent(rulesPattern, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Location", "/v1/alert-rules/r-1")
		created.ServeHTTP(writer, request)
	}))
	first := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	second := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	if second.Header().Get("Location") != "/v1/alert-rules/r-1" {
		t.Fatalf("replayed location = %q", second.Header().Get("Location"))
	}
	if route.count() != 1 || first.Code != http.StatusCreated || second.Code != http.StatusCreated || second.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("calls = %d, first = %d, second = %d %v", route.count(), first.Code, second.Code, second.Header())
	}
	if strings.TrimSpace(second.Body.String()) != `{"id":"r-1"}` || first.Header().Get("Idempotent-Replayed") != "" {
		t.Fatalf("second body = %s", second.Body.String())
	}
	if input := rig.idempotency.inputs[0]; input.Scope != rulesPattern[:4]+":"+rulesPattern || input.TenantID != "t-1" || len(input.Fingerprint) != 64 {
		t.Fatalf("input = %+v", input)
	}
}

func TestReplayIdempotent_KeyReused(t *testing.T) {
	rig := newTestRig()
	handler := rig.router.replayIdempotent(rulesPattern, (&capturedRequest{}).handler(http.StatusCreated, `{"id":"r-1"}`))
	serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	if response := serve(handler, idempotentRequest(t, "key-1", `{"name":"b"}`)); response.Code != http.StatusConflict {
		t.Fatalf("status = %d", response.Code)
	}
}

func TestReplayIdempotent_ConflictStored(t *testing.T) {
	rig := newTestRig()
	calls := 0
	conflicting := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls++
		writeError(writer, request, fmt.Errorf("saving: %w", watch.ErrDuplicateName))
	})
	handler := rig.router.replayIdempotent(rulesPattern, conflicting)
	first := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	second := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	if first.Code != http.StatusConflict || second.Code != http.StatusConflict || second.Header().Get("Idempotent-Replayed") != "true" || calls != 1 {
		t.Fatalf("first = %d, second = %d %v, calls = %d", first.Code, second.Code, second.Header(), calls)
	}
}

func TestReplayIdempotent_NothingStoredOn5xx(t *testing.T) {
	rig := newTestRig()
	route := &capturedRequest{}
	handler := rig.router.replayIdempotent(rulesPattern, route.handler(http.StatusServiceUnavailable, `{"title":"down"}`))
	first := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	if first.Code != http.StatusServiceUnavailable || route.count() != 2 || len(rig.idempotency.stored) != 0 {
		t.Fatalf("first = %d, calls = %d, stored = %d", first.Code, route.count(), len(rig.idempotency.stored))
	}
}

func TestReplayIdempotent_HidesSecret(t *testing.T) {
	rig := newTestRig()
	handler := rig.router.replayIdempotent(rulesPattern, (&capturedRequest{}).handler(http.StatusCreated, `{"id":"r-1","secret":"whsec_1"}`))
	first := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	replay := serve(handler, idempotentRequest(t, "key-1", `{"name":"a"}`))
	if !strings.Contains(first.Body.String(), "whsec_1") || strings.Contains(replay.Body.String(), "secret") || replay.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("first = %s, replay = %s", first.Body.String(), replay.Body.String())
	}
}

func TestReplayIdempotent_PassThroughAndErrors(t *testing.T) {
	rig := newTestRig()
	route := &capturedRequest{}
	handler := rig.router.replayIdempotent(rulesPattern, route.handler(http.StatusOK, ""))
	serve(handler, withActor(httptest.NewRequest(http.MethodPost, "/v1/alert-rules", strings.NewReader("{}")), userActor(t)))
	getWithKey := withActor(httptest.NewRequest(http.MethodGet, "/v1/alert-rules", nil), userActor(t))
	getWithKey.Header.Set(idempotencyKeyHeader, "key-1")
	serve(handler, getWithKey)
	if route.count() != 2 || len(rig.idempotency.inputs) != 0 {
		t.Fatalf("calls = %d, inputs = %d", route.count(), len(rig.idempotency.inputs))
	}
	if response := serve(handler, idempotentRequest(t, "key-2", `{"name":"`+strings.Repeat("a", 65<<10)+`"}`)); response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("large body = %d", response.Code)
	}
	rig.idempotency.stored["t-1|POST:"+rulesPattern+"|key-3"] = storedOutcome{fingerprint: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", snapshot: []byte("broken")}
	if response := serve(handler, idempotentRequest(t, "key-3", "")); response.Code != http.StatusInternalServerError {
		t.Fatalf("broken snapshot = %d", response.Code)
	}
	if !errors.Is(fmt.Errorf("%w: 503", errServerFailure), errServerFailure) {
		t.Fatal("server failure sentinel")
	}
}
