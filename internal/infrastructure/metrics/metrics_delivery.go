package metrics

import "github.com/prometheus/client_golang/prometheus"

type DeliveryRecorder struct {
	deliveries     *prometheus.CounterVec
	blocked        *prometheus.CounterVec
	archiveObjects *prometheus.CounterVec
	archiveRecords *prometheus.CounterVec
}

func NewDeliveryRecorder(registry prometheus.Registerer) DeliveryRecorder {
	return DeliveryRecorder{
		deliveries:     registerCounter(registry, "webhook_deliveries_total", "Webhook delivery attempts by status.", "status"),
		blocked:        registerCounter(registry, "webhook_blocked_total", "Blocked webhook destinations by reason.", "reason"),
		archiveObjects: registerCounter(registry, "archive_objects_total", "Archive objects written."),
		archiveRecords: registerCounter(registry, "archive_records_total", "Records written to archive objects."),
	}
}

func (r DeliveryRecorder) CountDelivery(status string) {
	r.deliveries.WithLabelValues(status).Inc()
}

func (r DeliveryRecorder) CountBlocked(reason string) {
	r.blocked.WithLabelValues(reason).Inc()
}

func (r DeliveryRecorder) CountArchived(records int) {
	r.archiveObjects.WithLabelValues().Inc()
	r.archiveRecords.WithLabelValues().Add(float64(records))
}
