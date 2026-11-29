package consumer

import (
	"context"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

type SignalStore interface {
	StoreBatch(ctx context.Context, records []indexing.EnrichedSignal) (indexing.StoreReport, error)
}

type IndexHandler struct {
	store SignalStore
	skips SkipRecorder
}

func NewIndexHandler(store SignalStore, skips SkipRecorder) *IndexHandler {
	return &IndexHandler{store: store, skips: skips}
}

func (h *IndexHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	signals := decodeCounting(records, h.skips, decodeEnrichedSignal)
	if len(signals) == 0 {
		return commitEveryOffset(records), nil
	}
	_, err := h.store.StoreBatch(ctx, signals)
	return settleWhole(records, err)
}

func decodeEnrichedSignal(record Record) (indexing.EnrichedSignal, error) {
	message := &eventsv1.EnrichedSignal{}
	if err := decodeEvent(record, message); err != nil {
		return indexing.EnrichedSignal{}, err
	}
	classification := message.GetClassification()
	return indexing.EnrichedSignal{
		TenantID: message.GetTenantId(), WatchIDs: message.GetWatchIds(),
		Signal: indexing.RawSignal(readRawSignal(message.GetSignal())), MatchedAt: message.GetMatchedAt().AsTime(),
		Classification: indexing.Classification{
			Topics: classification.GetTopics(), Sentiment: classification.GetSentiment(), IsJobPosting: classification.GetIsJobPosting(),
			Summary: classification.GetSummary(), Language: classification.GetLanguage(),
			Classifier: message.GetClassifier(), ClassifiedAt: message.GetClassifiedAt().AsTime(),
		},
	}, nil
}
