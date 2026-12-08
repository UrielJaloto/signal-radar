package indexing

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

const (
	retentionPeriod = 90 * 24 * time.Hour
	purgeBatchSize  = 5000
)

var (
	ErrMissingTenant  = errors.New("missing tenant")
	ErrMissingWatch   = errors.New("missing watch")
	ErrSignalNotFound = errors.New("signal not found")
	ErrInvalidStatus  = signal.ErrInvalidStatus
)

type SignalRepository interface {
	InsertSignals(ctx context.Context, signals []StoredSignal) (int, error)
	WithdrawSignals(ctx context.Context, fingerprints []string) (int, error)
	UpdateStatus(ctx context.Context, change StatusChange) (bool, error)
	SearchSignals(ctx context.Context, query SearchQuery) ([]StoredSignal, error)
	SummarizeSignals(ctx context.Context, query SummaryQuery) (Summary, error)
	DeleteOlderThan(ctx context.Context, before time.Time, batchSize int) (int, error)
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
}

type Clock interface {
	Now() time.Time
}

type Service struct {
	settings    Settings
	signals     SignalRepository
	transaction Transaction
	clock       Clock
}

func NewService(settings Settings, signals SignalRepository, transaction Transaction, clock Clock) *Service {
	return &Service{settings: settings, signals: signals, transaction: transaction, clock: clock}
}

func (s *Service) StoreBatch(ctx context.Context, records []EnrichedSignal) (StoreReport, error) {
	if err := ctx.Err(); err != nil {
		return StoreReport{}, err
	}
	stored, withdrawn, skipped := s.splitRecords(records)
	report := StoreReport{Skipped: skipped}
	inserted, err := s.signals.InsertSignals(ctx, stored)
	if err != nil {
		return StoreReport{}, fmt.Errorf("inserting signals: %w", err)
	}
	report.Inserted = inserted
	if len(withdrawn) == 0 {
		return report, nil
	}
	report.Withdrawn, err = s.signals.WithdrawSignals(ctx, withdrawn)
	if err != nil {
		return StoreReport{}, fmt.Errorf("withdrawing signals: %w", err)
	}
	return report, nil
}

func (s *Service) splitRecords(records []EnrichedSignal) ([]StoredSignal, []string, int) {
	stored := make([]StoredSignal, 0, len(records))
	withdrawn := []string{}
	skipped := 0
	for _, record := range records {
		if record.Signal.Kind == signal.KindWithdrawn {
			withdrawn = append(withdrawn, record.Signal.Fingerprint)
			continue
		}
		converted, err := s.toStoredSignal(record)
		if err != nil {
			skipped++
			continue
		}
		stored = append(stored, converted)
	}
	return stored, withdrawn, skipped
}

func (s *Service) toStoredSignal(record EnrichedSignal) (StoredSignal, error) {
	if _, err := signal.NewSignal(toSignalInput(record.Signal)); err != nil {
		return StoredSignal{}, err
	}
	classification, err := signal.NewClassification(toClassificationInput(record.Classification))
	if err != nil {
		return StoredSignal{}, err
	}
	attributes := record.Signal.Attributes
	contentKey := signal.BuildContentKey(attributes[signal.AttributeOrganization], attributes[signal.AttributeTitle], s.settings.ContentKeyStopWords)
	return record.buildStoredSignal(classification, foldText(record.Signal.Text), contentKey), nil
}

func foldText(text string) string {
	words := signal.ExtractWords(text)
	for index, word := range words {
		words[index] = signal.ReplaceSymbols(word)
	}
	return strings.Join(words, " ")
}

func (s *Service) Search(ctx context.Context, input SearchInput) (SearchOutput, error) {
	query, err := buildSearchQuery(ctx, input)
	if err != nil {
		return SearchOutput{}, err
	}
	var found []StoredSignal
	err = s.transaction.Run(ctx, input.TenantID, func(ctx context.Context) error {
		var searchError error
		found, searchError = s.signals.SearchSignals(ctx, query)
		return searchError
	})
	if err != nil {
		return SearchOutput{}, fmt.Errorf("searching signals: %w", err)
	}
	return buildSearchOutput(found, query.Limit)
}

func buildSearchQuery(ctx context.Context, input SearchInput) (SearchQuery, error) {
	if err := validateTenant(ctx, input.TenantID); err != nil {
		return SearchQuery{}, err
	}
	expression, err := parseOptionalQuery(input.Query)
	if err != nil {
		return SearchQuery{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return SearchQuery{}, err
	}
	return SearchQuery{
		TenantID: input.TenantID, Query: expression, Filters: input.Filters, From: input.From, To: input.To, Cursor: cursor, Limit: limit,
		IsAscending: input.IsAscending,
	}, nil
}

func parseOptionalQuery(text string) (watch.Query, error) {
	if text == "" {
		return watch.Query{}, nil
	}
	return watch.ParseQuery(text)
}

func buildSearchOutput(found []StoredSignal, limit page.Limit) (SearchOutput, error) {
	if len(found) < int(limit) {
		return SearchOutput{Signals: found}, nil
	}
	last := found[len(found)-1]
	next, err := page.NewCursor(last.PublishedAt, last.Fingerprint)
	if err != nil {
		return SearchOutput{}, fmt.Errorf("building next cursor: %w", err)
	}
	return SearchOutput{Signals: found, NextCursor: next.Encode()}, nil
}

func (s *Service) Summarize(ctx context.Context, input SummaryInput) (Summary, error) {
	if err := validateTenant(ctx, input.TenantID); err != nil {
		return Summary{}, err
	}
	if input.WatchID == "" {
		return Summary{}, ErrMissingWatch
	}
	var summary Summary
	err := s.transaction.Run(ctx, input.TenantID, func(ctx context.Context) error {
		var summaryError error
		summary, summaryError = s.signals.SummarizeSignals(ctx, SummaryQuery(input))
		return summaryError
	})
	if err != nil {
		return Summary{}, fmt.Errorf("summarizing signals: %w", err)
	}
	return summary, nil
}

func (s *Service) PurgeExpired(ctx context.Context) (int, error) {
	cutoff := s.clock.Now().Add(-retentionPeriod)
	total := 0
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		deleted, err := s.signals.DeleteOlderThan(ctx, cutoff, purgeBatchSize)
		if err != nil {
			return total, fmt.Errorf("deleting expired signals: %w", err)
		}
		total += deleted
		if deleted < purgeBatchSize {
			return total, nil
		}
	}
}

func validateTenant(ctx context.Context, tenantID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tenantID == "" {
		return ErrMissingTenant
	}
	return nil
}
