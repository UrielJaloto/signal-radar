package matching

import (
	"runtime"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
)

const minimumChunkSize = 256

type batchOutcome struct {
	matched    []MatchedSignal
	increments []trend.Increment
	invalid    []RawSignal
}

func (s *Service) matchChunks(matcher match.Matcher, batch []RawSignal) batchOutcome {
	chunks := splitIntoChunks(batch, runtime.GOMAXPROCS(0))
	outcomes := make([]batchOutcome, len(chunks))
	var group sync.WaitGroup
	for position, chunk := range chunks {
		group.Go(func() { outcomes[position] = s.matchChunk(matcher, chunk) })
	}
	group.Wait()
	return mergeOutcomes(outcomes)
}

func splitIntoChunks(batch []RawSignal, workers int) [][]RawSignal {
	size := max(minimumChunkSize, (len(batch)+workers-1)/workers)
	chunks := make([][]RawSignal, 0, (len(batch)+size-1)/size)
	for start := 0; start < len(batch); start += size {
		chunks = append(chunks, batch[start:min(start+size, len(batch))])
	}
	return chunks
}

func (s *Service) matchChunk(matcher match.Matcher, chunk []RawSignal) batchOutcome {
	var outcome batchOutcome
	for _, raw := range chunk {
		if raw.Kind == signal.KindWithdrawn {
			outcome.appendWithdrawal(raw, s.clock.Now())
			continue
		}
		decoded, err := toSignal(raw)
		if err != nil {
			outcome.invalid = append(outcome.invalid, raw)
			continue
		}
		matches := matcher.Match(decoded)
		if len(matches) == 0 {
			continue
		}
		outcome.matched = append(outcome.matched, toMatchedSignal(raw, matches, s.clock.Now()))
		outcome.increments = append(outcome.increments, buildIncrements(decoded, matches)...)
	}
	return outcome
}

func (o *batchOutcome) appendWithdrawal(raw RawSignal, matchedAt time.Time) {
	if raw.Fingerprint == "" {
		o.invalid = append(o.invalid, raw)
		return
	}
	o.matched = append(o.matched, MatchedSignal{Signal: raw, MatchedAt: matchedAt})
}

func mergeOutcomes(outcomes []batchOutcome) batchOutcome {
	var merged batchOutcome
	for _, outcome := range outcomes {
		merged.matched = append(merged.matched, outcome.matched...)
		merged.increments = append(merged.increments, outcome.increments...)
		merged.invalid = append(merged.invalid, outcome.invalid...)
	}
	return merged
}
