package consumer

import (
	"context"
	"errors"
	"sync"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
)

type SignalEnricher interface {
	Enrich(ctx context.Context, record enrichment.MatchedSignal) (enrichment.Outcome, error)
}

type EnrichHandler struct {
	enricher    SignalEnricher
	parallelism int
	skips       SkipRecorder
}

func NewEnrichHandler(enricher SignalEnricher, parallelism int, skips SkipRecorder) *EnrichHandler {
	return &EnrichHandler{enricher: enricher, parallelism: max(parallelism, 1), skips: skips}
}

func (h *EnrichHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	failures := make([]error, len(records))
	slots := make(chan struct{}, h.parallelism)
	var group sync.WaitGroup
	for index, record := range records {
		slots <- struct{}{}
		group.Go(func() {
			defer func() { <-slots }()
			failures[index] = h.enrichRecord(ctx, record)
		})
	}
	group.Wait()
	return settleEach(records, failures, isEnrichmentPausing)
}

func (h *EnrichHandler) enrichRecord(ctx context.Context, record Record) error {
	matched, err := decodeMatchedSignal(record)
	if err != nil {
		h.skips.RecordSkipped(record.Topic, undecodableReason)
		return nil
	}
	_, err = h.enricher.Enrich(ctx, matched)
	return err
}

func isEnrichmentPausing(err error) bool {
	return isPausing(err) || errors.Is(err, enrichment.ErrClassifierUnavailable) || errors.Is(err, enrichment.ErrClassificationInProgress)
}

func decodeMatchedSignal(record Record) (enrichment.MatchedSignal, error) {
	message := &eventsv1.MatchedSignal{}
	if err := decodeEvent(record, message); err != nil {
		return enrichment.MatchedSignal{}, err
	}
	matches := make([]enrichment.TenantMatch, 0, len(message.GetMatches()))
	for _, match := range message.GetMatches() {
		matches = append(matches, enrichment.TenantMatch{TenantID: match.GetTenantId(), WatchIDs: match.GetWatchIds()})
	}
	return enrichment.MatchedSignal{
		Version: int(message.GetVersion()), Signal: enrichment.RawSignal(readRawSignal(message.GetSignal())),
		Matches: matches, MatchedAt: message.GetMatchedAt().AsTime(),
	}, nil
}
