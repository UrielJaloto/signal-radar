package metrics

import "github.com/prometheus/client_golang/prometheus"

var classifierBuckets = []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

var breakerStateValues = map[string]float64{"closed": 0, "half-open": 1, "open": 2}

type ClassifierRecorder struct {
	enriched     *prometheus.CounterVec
	duration     *prometheus.HistogramVec
	breakerState *prometheus.GaugeVec
}

func NewClassifierRecorder(registry prometheus.Registerer) ClassifierRecorder {
	return ClassifierRecorder{
		enriched:     registerCounter(registry, "signals_enriched_total", "Enriched records by outcome.", "outcome"),
		duration:     registerHistogram(registry, prometheus.HistogramOpts{Name: "classifier_duration_seconds", Help: "Classifier call duration.", Buckets: classifierBuckets}),
		breakerState: registerGauge(registry, "classifier_breaker_state", "Classifier breaker state: 0 closed, 1 half-open, 2 open."),
	}
}

func (r ClassifierRecorder) CountEnriched(outcome string) {
	r.enriched.WithLabelValues(outcome).Inc()
}

func (r ClassifierRecorder) RecordBreakerState(state string) {
	r.breakerState.WithLabelValues().Set(breakerStateValues[state])
}
