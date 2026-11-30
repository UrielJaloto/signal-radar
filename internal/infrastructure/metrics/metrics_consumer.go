package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type ConsumerRecorder struct {
	skipped       *prometheus.CounterVec
	lag           *prometheus.GaugeVec
	batchDuration *prometheus.HistogramVec
	pauses        *prometheus.CounterVec
	deadLettered  *prometheus.CounterVec
	matched       *prometheus.CounterVec
	indexed       *prometheus.CounterVec
	spikes        *prometheus.CounterVec
	watchesLoaded *prometheus.GaugeVec
}

func NewConsumerRecorder(registry prometheus.Registerer) ConsumerRecorder {
	return ConsumerRecorder{
		skipped:       registerCounter(registry, "records_skipped_total", "Records skipped by topic and reason.", "topic", "reason"),
		lag:           registerGauge(registry, "consumer_lag", "Records behind the end of each partition.", "topic", "partition"),
		batchDuration: registerHistogram(registry, prometheus.HistogramOpts{Name: "consumer_batch_duration_seconds", Help: "Time to process one fetched batch.", Buckets: prometheus.DefBuckets}, "topic"),
		pauses:        registerCounter(registry, "consumer_pauses_total", "Consumer pauses by topic and reason.", "topic", "reason"),
		deadLettered:  registerCounter(registry, "signals_dead_lettered_total", "Records sent to the dead letter topic."),
		matched:       registerCounter(registry, "signals_matched_total", "Signals that matched at least one watch."),
		indexed:       registerCounter(registry, "signals_indexed_total", "Signals stored in the search index."),
		spikes:        registerCounter(registry, "spikes_published_total", "Spikes published."),
		watchesLoaded: registerGauge(registry, "watches_loaded", "Watches compiled in the matcher."),
	}
}

func (r ConsumerRecorder) RecordSkipped(topic, reason string) {
	r.skipped.WithLabelValues(topic, reason).Inc()
}

func (r ConsumerRecorder) RecordLag(topic string, partition int32, lag int64) {
	r.lag.WithLabelValues(topic, strconv.Itoa(int(partition))).Set(float64(lag))
}

func (r ConsumerRecorder) ObserveBatchDuration(topic string, duration time.Duration) {
	r.batchDuration.WithLabelValues(topic).Observe(duration.Seconds())
}

func (r ConsumerRecorder) CountPause(topic, reason string) {
	r.pauses.WithLabelValues(topic, reason).Inc()
}

func (r ConsumerRecorder) CountDeadLettered() {
	r.deadLettered.WithLabelValues().Inc()
}

func (r ConsumerRecorder) CountMatched(count int) {
	r.matched.WithLabelValues().Add(float64(count))
}

func (r ConsumerRecorder) CountIndexed(count int) {
	r.indexed.WithLabelValues().Add(float64(count))
}

func (r ConsumerRecorder) CountSpikePublished() {
	r.spikes.WithLabelValues().Inc()
}

func (r ConsumerRecorder) SetWatchesLoaded(count int) {
	r.watchesLoaded.WithLabelValues().Set(float64(count))
}
