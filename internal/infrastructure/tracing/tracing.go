package tracing

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const (
	tracerName    = "github.com/UrielJaloto/signal-radar"
	samplingRatio = 0.1
)

var (
	ErrMissingTLS      = errors.New("tracing endpoint requires a tls configuration")
	ErrInvalidEndpoint = errors.New("invalid tracing endpoint")
)

type ProviderSettings struct {
	Endpoint   string
	Executable string
	TLS        *tls.Config
}

func StartProvider(ctx context.Context, settings ProviderSettings) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if settings.Endpoint == "" {
		otel.SetTracerProvider(noop.NewTracerProvider())
		return func(context.Context) error { return nil }, nil
	}
	if settings.TLS == nil {
		return nil, ErrMissingTLS
	}
	endpoint, err := url.Parse(settings.Endpoint)
	if err != nil || endpoint.Host == "" {
		return nil, fmt.Errorf("%w: %s", ErrInvalidEndpoint, settings.Endpoint)
	}
	exporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(endpoint.Host), otlptracegrpc.WithTLSCredentials(credentials.NewTLS(settings.TLS)))
	if err != nil {
		return nil, fmt.Errorf("creating trace exporter: %w", err)
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(samplingRatio))),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", settings.Executable))),
	)
	otel.SetTracerProvider(provider)
	return provider.Shutdown, nil
}

func WrapHTTPHandler(operation string, handler http.Handler) http.Handler {
	return otelhttp.NewHandler(handler, operation)
}

func WrapHTTPTransport(transport http.RoundTripper) http.RoundTripper {
	return otelhttp.NewTransport(transport)
}

func BuildGRPCServerOption() grpc.ServerOption {
	return grpc.StatsHandler(otelgrpc.NewServerHandler())
}

func BuildGRPCDialOption() grpc.DialOption {
	return grpc.WithStatsHandler(otelgrpc.NewClientHandler())
}

func ReadSpanIDs(ctx context.Context) (string, string, bool) {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return "", "", false
	}
	return spanContext.TraceID().String(), spanContext.SpanID().String(), true
}

func StartSpan(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, func(error)) {
	spanContext, span := otel.Tracer(tracerName).Start(ctx, name, trace.WithAttributes(attributes...))
	return spanContext, func(err error) {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}
