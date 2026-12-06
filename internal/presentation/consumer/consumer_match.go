package consumer

import (
	"context"
	"errors"
	"runtime"
	"sync"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
)

const (
	undecodableReason  = "undecodable"
	minimumDecodeChunk = 256
)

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

type decodedChunk[T any] struct {
	values   []T
	failures []error
}

func decodeEach[T any](records []Record, decode func(Record) (T, error)) ([]T, []error) {
	if len(records) <= minimumDecodeChunk {
		chunk := decodeChunk(records, decode)
		return chunk.values, chunk.failures
	}
	size := max(minimumDecodeChunk, (len(records)+runtime.GOMAXPROCS(0)-1)/runtime.GOMAXPROCS(0))
	chunks := make([]decodedChunk[T], (len(records)+size-1)/size)
	var group sync.WaitGroup
	for position := range chunks {
		part := records[position*size : min((position+1)*size, len(records))]
		group.Go(func() { chunks[position] = decodeChunk(part, decode) })
	}
	group.Wait()
	return mergeChunks(chunks, len(records))
}

func decodeChunk[T any](records []Record, decode func(Record) (T, error)) decodedChunk[T] {
	chunk := decodedChunk[T]{values: make([]T, 0, len(records))}
	for _, record := range records {
		value, err := decode(record)
		if err != nil {
			chunk.failures = append(chunk.failures, err)
			continue
		}
		chunk.values = append(chunk.values, value)
	}
	return chunk
}

func mergeChunks[T any](chunks []decodedChunk[T], capacity int) ([]T, []error) {
	values := make([]T, 0, capacity)
	var failures []error
	for _, chunk := range chunks {
		values = append(values, chunk.values...)
		failures = append(failures, chunk.failures...)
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
