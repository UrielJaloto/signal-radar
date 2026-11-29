package consumer

import (
	"context"
	"errors"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
)

const undecodableReason = "undecodable"

type SignalMatcher interface {
	MatchBatch(ctx context.Context, batch []matching.RawSignal) (matching.MatchReport, error)
}

type MatchHandler struct {
	matcher SignalMatcher
	skips   SkipRecorder
}

type WatchChangeDecoder struct{}

func NewMatchHandler(matcher SignalMatcher, skips SkipRecorder) *MatchHandler {
	return &MatchHandler{matcher: matcher, skips: skips}
}

func (h *MatchHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	signals := decodeCounting(records, h.skips, decodeRawSignal)
	if len(signals) == 0 {
		return commitEveryOffset(records), nil
	}
	_, err := h.matcher.MatchBatch(ctx, signals)
	return settleWhole(records, err)
}

func (WatchChangeDecoder) DecodeWatchChanges(records []Record) ([]matching.WatchChange, error) {
	changes, failures := decodeEach(records, decodeWatchChange)
	return changes, errors.Join(failures...)
}

func decodeRawSignal(record Record) (matching.RawSignal, error) {
	message := &eventsv1.RawSignal{}
	if err := decodeEvent(record, message); err != nil {
		return matching.RawSignal{}, err
	}
	return readRawSignal(message), nil
}

func readRawSignal(message *eventsv1.RawSignal) matching.RawSignal {
	return matching.RawSignal{
		Source: message.GetSource(), ExternalID: message.GetExternalId(), Fingerprint: message.GetFingerprint(), URL: message.GetUrl(),
		AuthorHandle: message.GetAuthorHandle(), Language: message.GetLanguage(), Text: message.GetText(),
		PublishedAt: message.GetPublishedAt().AsTime(), ReceivedAt: message.GetReceivedAt().AsTime(),
	}
}

func decodeWatchChange(record Record) (matching.WatchChange, error) {
	tenantID, watchID, err := splitKey(record.Key)
	if err != nil {
		return matching.WatchChange{}, err
	}
	if record.Value == nil {
		return matching.WatchChange{TenantID: tenantID, WatchID: watchID, IsDeleted: true}, nil
	}
	message := &eventsv1.WatchChange{}
	if err := decodeEvent(record, message); err != nil {
		return matching.WatchChange{}, err
	}
	return matching.WatchChange{
		TenantID: tenantID, WatchID: watchID, Name: message.GetName(), Query: message.GetQuery(),
		Sources: message.GetSources(), Languages: message.GetLanguages(), IsEnabled: message.GetIsEnabled(),
	}, nil
}

func decodeEach[T any](records []Record, decode func(Record) (T, error)) ([]T, []error) {
	values := make([]T, 0, len(records))
	var failures []error
	for _, record := range records {
		value, err := decode(record)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		values = append(values, value)
	}
	return values, failures
}

func decodeCounting[T any](records []Record, skips SkipRecorder, decode func(Record) (T, error)) []T {
	values, failures := decodeEach(records, decode)
	for range failures {
		skips.RecordSkipped(records[0].Topic, undecodableReason)
	}
	return values
}
