package metrics

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var requestBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type HTTPRecorder struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

type EdgeRecorder struct {
	fallbacks              *prometheus.CounterVec
	authenticationFailures *prometheus.CounterVec
	websockets             *prometheus.GaugeVec
}

func NewHTTPRecorder(registry prometheus.Registerer) HTTPRecorder {
	return HTTPRecorder{
		requests: registerCounter(registry, "http_requests_total", "HTTP requests by route, method and status code.", "route", "method", "code"),
		duration: registerHistogram(registry, prometheus.HistogramOpts{Name: "http_request_duration_seconds", Help: "HTTP request duration by route and method.", Buckets: requestBuckets}, "route", "method"),
	}
}

func (r HTTPRecorder) WrapRoute(pattern string, next http.Handler) http.Handler {
	route := prometheus.Labels{"route": pattern}
	counted := promhttp.InstrumentHandlerCounter(r.requests.MustCurryWith(route), next)
	return promhttp.InstrumentHandlerDuration(r.duration.MustCurryWith(route), counted)
}

func NewEdgeRecorder(registry prometheus.Registerer) EdgeRecorder {
	return EdgeRecorder{
		fallbacks:              registerCounter(registry, "rate_limiter_fallback_total", "Requests limited by the in-memory fallback bucket."),
		authenticationFailures: registerCounter(registry, "auth_failures_total", "Rejected requests by status code.", "code"),
		websockets:             registerGauge(registry, "websocket_connections", "Open live WebSocket connections."),
	}
}

func (r EdgeRecorder) CountRateLimiterFallback() {
	r.fallbacks.WithLabelValues().Inc()
}

func (r EdgeRecorder) CountAuthFailure(code int) {
	r.authenticationFailures.WithLabelValues(strconv.Itoa(code)).Inc()
}

func (r EdgeRecorder) AddWebSocketConnections(delta int) {
	r.websockets.WithLabelValues().Add(float64(delta))
}
