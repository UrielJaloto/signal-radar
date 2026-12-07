package ingestion

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const minimumChunkSize = 256

type batchOutcome struct {
	published   int
	dropReasons []string
	err         error
}

func (s *Service) publishChunks(ctx context.Context, items []SourceItem) batchOutcome {
	chunks := splitIntoChunks(items, runtime.GOMAXPROCS(0))
	receivedAt := s.clock.Now()
	if len(chunks) == 1 {
		return s.publishChunk(ctx, chunks[0], receivedAt)
	}
	outcomes := make([]batchOutcome, len(chunks))
	var group sync.WaitGroup
	for position, chunk := range chunks {
		group.Go(func() { outcomes[position] = s.publishChunk(ctx, chunk, receivedAt) })
	}
	group.Wait()
	return mergeOutcomes(outcomes)
}

func splitIntoChunks(items []SourceItem, workers int) [][]SourceItem {
	size := max(minimumChunkSize, (len(items)+workers-1)/workers)
	chunks := make([][]SourceItem, 0, (len(items)+size-1)/size)
	for start := 0; start < len(items); start += size {
		chunks = append(chunks, items[start:min(start+size, len(items))])
	}
	return chunks
}

func (s *Service) publishChunk(ctx context.Context, chunk []SourceItem, receivedAt time.Time) batchOutcome {
	var outcome batchOutcome
	for _, item := range chunk {
		raw, err := s.buildRawSignal(item, receivedAt)
		reason, isDropped := findDropReason(err)
		if isDropped {
			outcome.dropReasons = append(outcome.dropReasons, reason)
			continue
		}
		if err != nil {
			return batchOutcome{err: err}
		}
		if err := s.publisher.PublishRaw(ctx, raw); err != nil {
			return batchOutcome{err: fmt.Errorf("publishing raw signal: %w", err)}
		}
		outcome.published++
	}
	return outcome
}

func (s *Service) buildRawSignal(item SourceItem, receivedAt time.Time) (RawSignal, error) {
	if item.IsWithdrawal {
		withdrawal, err := signal.NewWithdrawal(s.connector.Source(), item.ExternalID, item.PublishedAt)
		return toWithdrawnRawSignal(withdrawal, receivedAt), err
	}
	built, err := signal.NewSignal(s.buildInput(item, receivedAt))
	return toRawSignal(built), err
}

func (s *Service) buildInput(item SourceItem, receivedAt time.Time) signal.SignalInput {
	return signal.SignalInput{
		Source: s.connector.Source(), ExternalID: item.ExternalID, URL: item.URL, AuthorHandle: item.AuthorHandle,
		Language: item.Language, Text: item.Text, PublishedAt: item.PublishedAt, ReceivedAt: receivedAt,
		Attributes: item.Attributes,
	}
}

func mergeOutcomes(outcomes []batchOutcome) batchOutcome {
	var merged batchOutcome
	for _, outcome := range outcomes {
		if outcome.err != nil && merged.err == nil {
			merged.err = outcome.err
		}
		merged.published += outcome.published
		merged.dropReasons = append(merged.dropReasons, outcome.dropReasons...)
	}
	return merged
}
