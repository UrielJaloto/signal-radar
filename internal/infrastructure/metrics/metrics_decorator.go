package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const (
	statusSucceeded = "succeeded"
	statusFailed    = "failed"
)

type CountingRawPublisher struct {
	next     ingestion.RawPublisher
	recorder IngestRecorder
	topic    string
}

type CountingMatchedPublisher struct {
	next     matching.MatchedPublisher
	recorder ConsumerRecorder
}

type TimingClassifier struct {
	next     enrichment.Classifier
	recorder ClassifierRecorder
}

type CountingWebhookSender struct {
	next     alerting.WebhookSender
	recorder DeliveryRecorder
}

type CountingSignalRepository struct {
	indexing.SignalRepository
	recorder ConsumerRecorder
}

type CountingObjectWriter struct {
	next     archiving.ObjectWriter
	recorder DeliveryRecorder
}

type CountingSpikePublisher struct {
	next     trending.SpikePublisher
	recorder ConsumerRecorder
}

func NewCountingRawPublisher(next ingestion.RawPublisher, recorder IngestRecorder, topic string) CountingRawPublisher {
	return CountingRawPublisher{next: next, recorder: recorder, topic: topic}
}

func (p CountingRawPublisher) PublishRaw(ctx context.Context, raw ingestion.RawSignal) error {
	started := time.Now()
	if err := p.next.PublishRaw(ctx, raw); err != nil {
		return err
	}
	p.recorder.ObserveProducerLatency(p.topic, time.Since(started))
	p.recorder.CountIngested(raw.Source)
	return nil
}

func NewCountingMatchedPublisher(next matching.MatchedPublisher, recorder ConsumerRecorder) CountingMatchedPublisher {
	return CountingMatchedPublisher{next: next, recorder: recorder}
}

func (p CountingMatchedPublisher) PublishMatched(ctx context.Context, matched []matching.MatchedSignal) error {
	if err := p.next.PublishMatched(ctx, matched); err != nil {
		return err
	}
	p.recorder.CountMatched(len(matched))
	return nil
}

func NewTimingClassifier(next enrichment.Classifier, recorder ClassifierRecorder) TimingClassifier {
	return TimingClassifier{next: next, recorder: recorder}
}

func (c TimingClassifier) Classify(ctx context.Context, request enrichment.ClassificationRequest) (enrichment.ClassificationResponse, error) {
	timer := prometheus.NewTimer(c.recorder.duration.WithLabelValues())
	defer timer.ObserveDuration()
	response, err := c.next.Classify(ctx, request)
	if reader, isReader := c.next.(breakerStateReader); isReader {
		c.recorder.RecordBreakerState(reader.BreakerState())
	}
	return response, err
}

type breakerStateReader interface {
	BreakerState() string
}

func NewCountingWebhookSender(next alerting.WebhookSender, recorder DeliveryRecorder) CountingWebhookSender {
	return CountingWebhookSender{next: next, recorder: recorder}
}

func (s CountingWebhookSender) SendWebhook(ctx context.Context, request alerting.WebhookRequest) error {
	if err := s.next.SendWebhook(ctx, request); err != nil {
		s.recorder.CountDelivery(statusFailed)
		return err
	}
	s.recorder.CountDelivery(statusSucceeded)
	return nil
}

func NewCountingSignalRepository(next indexing.SignalRepository, recorder ConsumerRecorder) CountingSignalRepository {
	return CountingSignalRepository{SignalRepository: next, recorder: recorder}
}

func (r CountingSignalRepository) InsertSignals(ctx context.Context, signals []indexing.StoredSignal) (int, error) {
	inserted, err := r.SignalRepository.InsertSignals(ctx, signals)
	if err != nil {
		return inserted, err
	}
	r.recorder.CountIndexed(inserted)
	return inserted, nil
}

func NewCountingObjectWriter(next archiving.ObjectWriter, recorder DeliveryRecorder) CountingObjectWriter {
	return CountingObjectWriter{next: next, recorder: recorder}
}

func (w CountingObjectWriter) WriteBatch(ctx context.Context, batch archiving.ObjectBatch) error {
	if err := w.next.WriteBatch(ctx, batch); err != nil {
		return err
	}
	w.recorder.CountArchived(len(batch.Records))
	return nil
}

func NewCountingSpikePublisher(next trending.SpikePublisher, recorder ConsumerRecorder) CountingSpikePublisher {
	return CountingSpikePublisher{next: next, recorder: recorder}
}

func (p CountingSpikePublisher) PublishSpike(ctx context.Context, spike trending.Spike) error {
	if err := p.next.PublishSpike(ctx, spike); err != nil {
		return err
	}
	p.recorder.CountSpikePublished()
	return nil
}
