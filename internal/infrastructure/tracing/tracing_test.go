package tracing

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

var errQuery = errors.New("query failed")

func installRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	return recorder
}

func TestStartProvider_EmptyEndpoint(t *testing.T) {
	shutdown, err := StartProvider(context.Background(), ProviderSettings{Executable: "radar-api"})
	if err != nil || shutdown(context.Background()) != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestStartProvider_RequiresTLS(t *testing.T) {
	if _, err := StartProvider(context.Background(), ProviderSettings{Endpoint: "https://collector:4317"}); !errors.Is(err, ErrMissingTLS) {
		t.Fatalf("error = %v, want %v", err, ErrMissingTLS)
	}
}

func TestStartProvider_InvalidEndpoint(t *testing.T) {
	settings := ProviderSettings{Endpoint: "collector", TLS: &tls.Config{MinVersion: tls.VersionTLS12}}
	if _, err := StartProvider(context.Background(), settings); !errors.Is(err, ErrInvalidEndpoint) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidEndpoint)
	}
}

func TestStartProvider_Exporter(t *testing.T) {
	previous := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	settings := ProviderSettings{Endpoint: "https://127.0.0.1:4317", Executable: "radar-api", TLS: &tls.Config{MinVersion: tls.VersionTLS12}}
	shutdown, err := StartProvider(context.Background(), settings)
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown error = %v", err)
	}
}

func TestPropagator_InjectHeaders_RoundTrip(t *testing.T) {
	installRecorder(t)
	ctx, finish := StartSpan(context.Background(), "publish")
	defer finish(nil)
	propagator := NewPropagator()
	extracted := propagator.ExtractHeaders(context.Background(), propagator.InjectHeaders(ctx))
	if trace.SpanContextFromContext(extracted).TraceID() != trace.SpanContextFromContext(ctx).TraceID() {
		t.Fatal("trace id lost in the round trip")
	}
}

func TestStartSpan_RecordsError(t *testing.T) {
	recorder := installRecorder(t)
	_, finish := StartSpan(context.Background(), "postgres.query", attribute.String("db.operation", "select"))
	finish(errQuery)
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "postgres.query" || spans[0].Status().Code != codes.Error {
		t.Fatalf("spans = %v", spans)
	}
}

func TestWrapHTTPHandler_CreatesSpan(t *testing.T) {
	recorder := installRecorder(t)
	handler := WrapHTTPHandler("api", http.NotFoundHandler())
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/watches", nil))
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindServer {
		t.Fatalf("spans = %v", spans)
	}
}

func TestWrapHTTPTransport_CreatesClientSpan(t *testing.T) {
	recorder := installRecorder(t)
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	client := &http.Client{Transport: WrapHTTPTransport(http.DefaultTransport)}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	response.Body.Close()
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindClient {
		t.Fatalf("spans = %v", spans)
	}
}

func TestBuildGRPCOptions(t *testing.T) {
	if BuildGRPCServerOption() == nil || BuildGRPCDialOption() == nil {
		t.Fatal("grpc options are nil")
	}
}

func TestReadSpanIDs_Cases(t *testing.T) {
	installRecorder(t)
	ctx, finish := StartSpan(context.Background(), "work")
	defer finish(nil)
	spanContext := trace.SpanContextFromContext(ctx)
	traceID, spanID, ok := ReadSpanIDs(ctx)
	if !ok || traceID != spanContext.TraceID().String() || spanID != spanContext.SpanID().String() {
		t.Fatalf("ids = %s %s %t", traceID, spanID, ok)
	}
	if _, _, ok := ReadSpanIDs(context.Background()); ok {
		t.Fatal("ids reported without a span")
	}
}

func TestStartProvider_ExporterFailure(t *testing.T) {
	settings := ProviderSettings{Endpoint: "https://[fe80::1%25en0]:4317", TLS: &tls.Config{MinVersion: tls.VersionTLS12}}
	if _, err := StartProvider(context.Background(), settings); err == nil {
		t.Fatal("exporter with an unparsable target started")
	}
}
