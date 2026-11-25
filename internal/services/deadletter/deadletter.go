package deadletter

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	maximumReplayRange = 7 * 24 * time.Hour
	publishBatchSize   = 100
)

var ErrInvalidRange = errors.New("invalid replay range")

type DeadLetterReader interface {
	ReadDeadLetters(ctx context.Context, query DeadLetterQuery, visit func(context.Context, DeadLetter) error) error
}

type MatchedPublisher interface {
	PublishMatched(ctx context.Context, matched []MatchedSignal) error
}

type Service struct {
	reader    DeadLetterReader
	publisher MatchedPublisher
}

type replayRun struct {
	service *Service
	input   ReplayInput
	pending []MatchedSignal
	report  ReplayReport
}

func NewService(reader DeadLetterReader, publisher MatchedPublisher) *Service {
	return &Service{reader: reader, publisher: publisher}
}

func (s *Service) ReplayDeadLetters(ctx context.Context, input ReplayInput) (ReplayReport, error) {
	if err := ctx.Err(); err != nil {
		return ReplayReport{}, err
	}
	if !input.From.Before(input.To) || input.To.Sub(input.From) > maximumReplayRange {
		return ReplayReport{}, ErrInvalidRange
	}
	run := &replayRun{service: s, input: input, pending: make([]MatchedSignal, 0, publishBatchSize)}
	if err := s.reader.ReadDeadLetters(ctx, DeadLetterQuery(input), run.collectDeadLetter); err != nil {
		return run.report, fmt.Errorf("reading dead letters: %w", err)
	}
	if err := run.publishPending(ctx); err != nil {
		return run.report, err
	}
	return run.report, nil
}

func (r *replayRun) collectDeadLetter(ctx context.Context, letter DeadLetter) error {
	if letter.DeadLetteredAt.Before(r.input.From) || letter.DeadLetteredAt.After(r.input.To) {
		return nil
	}
	r.report.Read++
	r.pending = append(r.pending, letter.Record)
	if len(r.pending) < publishBatchSize {
		return nil
	}
	return r.publishPending(ctx)
}

func (r *replayRun) publishPending(ctx context.Context) error {
	if len(r.pending) == 0 {
		return nil
	}
	if err := r.service.publisher.PublishMatched(ctx, r.pending); err != nil {
		return fmt.Errorf("publishing replayed records: %w", err)
	}
	r.report.Published += len(r.pending)
	r.pending = make([]MatchedSignal, 0, publishBatchSize)
	return nil
}
