package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type IngestRecorder struct {
	ingested        *prometheus.CounterVec
	dropped         *prometheus.CounterVec
	pollFailures    *prometheus.CounterVec
	producerLatency *prometheus.HistogramVec
}

func NewIngestRecorder(registry prometheus.Registerer) IngestRecorder {
	return IngestRecorder{
		ingested:        registerCounter(registry, "signals_ingested_total", "Signals published to the raw topic by source.", "source"),
		dropped:         registerCounter(registry, "signals_dropped_total", "Source items dropped by source and reason.", "source", "reason"),
		pollFailures:    registerCounter(registry, "poll_failures_total", "Failed source polls by source.", "source"),
		producerLatency: registerHistogram(registry, prometheus.HistogramOpts{Name: "producer_latency_seconds", Help: "Time until the broker acknowledged a record.", Buckets: prometheus.DefBuckets}, "topic"),
	}
}

func (r IngestRecorder) CountIngested(source string) {
	r.ingested.WithLabelValues(source).Inc()
}

func (r IngestRecorder) CountDropped(source, reason string) {
	r.dropped.WithLabelValues(source, reason).Inc()
}

func (r IngestRecorder) RecordPollFailure(source string) {
	r.pollFailures.WithLabelValues(source).Inc()
}

func (r IngestRecorder) ObserveProducerLatency(topic string, latency time.Duration) {
	r.producerLatency.WithLabelValues(topic).Observe(latency.Seconds())
}
