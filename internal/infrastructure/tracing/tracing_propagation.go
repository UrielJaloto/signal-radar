package tracing

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
)

type Propagator struct {
	propagator propagation.TextMapPropagator
}

func NewPropagator() Propagator {
	return Propagator{propagator: propagation.TraceContext{}}
}

func (p Propagator) InjectHeaders(ctx context.Context) map[string]string {
	headers := propagation.MapCarrier{}
	p.propagator.Inject(ctx, headers)
	return headers
}

func (p Propagator) ExtractHeaders(ctx context.Context, headers map[string]string) context.Context {
	return p.propagator.Extract(ctx, propagation.MapCarrier(headers))
}
