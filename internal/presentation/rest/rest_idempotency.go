package rest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
)

const idempotencyKeyHeader = "Idempotency-Key"

var secretFields = []string{"secret", "token"}

type IdempotencyExecutor interface {
	Execute(ctx context.Context, input idempotency.ExecuteInput, work func(context.Context) ([]byte, error)) (idempotency.Outcome, error)
}

type responseSnapshot struct {
	Status   int    `json:"status"`
	Location string `json:"location,omitempty"`
	Body     []byte `json:"body,omitempty"`
}

type responseRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newResponseRecorder() *responseRecorder {
	return &responseRecorder{header: http.Header{}, status: http.StatusOK}
}

func (r *responseRecorder) Header() http.Header {
	return r.header
}

func (r *responseRecorder) WriteHeader(status int) {
	r.status = status
}

func (r *responseRecorder) Write(content []byte) (int, error) {
	return r.body.Write(content)
}

func (r *responseRecorder) copyTo(writer http.ResponseWriter) {
	for name, values := range r.header {
		writer.Header()[name] = values
	}
	writer.WriteHeader(r.status)
	_, _ = writer.Write(r.body.Bytes())
}

func (r *router) replayIdempotent(pattern string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		key := request.Header.Get(idempotencyKeyHeader)
		if key == "" || !isIdempotentMethod(request.Method) {
			next.ServeHTTP(writer, request)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(nil, request.Body, maximumBodyBytes))
		if err != nil {
			writeError(writer, request, classifyDecodeError(err))
			return
		}
		fingerprint := sha256.Sum256(body)
		input := idempotency.ExecuteInput{TenantID: readActor(request.Context()).TenantID(), Scope: request.Method + ":" + pattern, Key: key, Fingerprint: hex.EncodeToString(fingerprint[:])}
		recorder := newResponseRecorder()
		outcome, err := r.dependencies.Guards.Idempotency.Execute(request.Context(), input, func(ctx context.Context) ([]byte, error) {
			replayable := request.WithContext(ctx)
			replayable.Body = io.NopCloser(bytes.NewReader(body))
			next.ServeHTTP(recorder, replayable)
			return encodeSnapshot(recorder)
		})
		presentOutcome(writer, request, recorder, outcome, err)
	})
}

func presentOutcome(writer http.ResponseWriter, request *http.Request, recorder *responseRecorder, outcome idempotency.Outcome, err error) {
	switch {
	case errors.Is(err, errServerFailure):
		recorder.copyTo(writer)
	case err != nil:
		writeError(writer, request, err)
	case outcome.IsReplay:
		writeReplay(writer, request, outcome.Snapshot)
	default:
		recorder.copyTo(writer)
	}
}

func writeReplay(writer http.ResponseWriter, request *http.Request, encoded []byte) {
	snapshot, err := decodeSnapshot(encoded)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	header := writer.Header()
	header.Set("Idempotent-Replayed", "true")
	if snapshot.Location != "" {
		header.Set("Location", snapshot.Location)
	}
	if len(snapshot.Body) > 0 {
		header.Set("Content-Type", "application/json")
	}
	writer.WriteHeader(snapshot.Status)
	_, _ = writer.Write(snapshot.Body)
}

func isIdempotentMethod(method string) bool {
	return method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch
}

func encodeSnapshot(recorder *responseRecorder) ([]byte, error) {
	if recorder.status >= http.StatusInternalServerError {
		return nil, fmt.Errorf("%w: %d", errServerFailure, recorder.status)
	}
	body, bodyErr := removeSecretFields(recorder.body.Bytes())
	encoded, err := json.Marshal(responseSnapshot{Status: recorder.status, Location: recorder.header.Get("Location"), Body: body})
	return encoded, errors.Join(bodyErr, err)
}

func decodeSnapshot(encoded []byte) (responseSnapshot, error) {
	var snapshot responseSnapshot
	if err := json.Unmarshal(encoded, &snapshot); err != nil {
		return responseSnapshot{}, fmt.Errorf("decoding idempotency snapshot: %w", err)
	}
	return snapshot, nil
}

func removeSecretFields(body []byte) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return body, nil
	}
	for _, name := range secretFields {
		delete(fields, name)
	}
	return json.Marshal(fields)
}
