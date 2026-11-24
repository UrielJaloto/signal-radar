package idempotency

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
)

const (
	recordLifetime = 24 * time.Hour
	purgeBatchSize = 1000
)

var (
	ErrInvalidKey = errors.New("invalid idempotency key")
	ErrKeyReused  = errors.New("idempotency key reused with a different request")
)

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type RecordRepository interface {
	LockRecord(ctx context.Context, scope string) (Record, bool, error)
	SaveRecord(ctx context.Context, record Record) error
	DeleteExpired(ctx context.Context, before time.Time, limit int) (int, error)
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
}

type Clock interface {
	Now() time.Time
}

type Service struct {
	records     RecordRepository
	transaction Transaction
	clock       Clock
}

func NewService(records RecordRepository, transaction Transaction, clock Clock) *Service {
	return &Service{records: records, transaction: transaction, clock: clock}
}

func (s *Service) Execute(ctx context.Context, input ExecuteInput, work func(context.Context) ([]byte, error)) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	if !keyPattern.MatchString(input.Key) {
		return Outcome{}, ErrInvalidKey
	}
	var outcome Outcome
	err := s.transaction.Run(ctx, input.TenantID, func(ctx context.Context) error {
		var runError error
		outcome, runError = s.runLockedOperation(ctx, input, work)
		return runError
	})
	if err != nil {
		return Outcome{}, fmt.Errorf("executing idempotent operation: %w", err)
	}
	return outcome, nil
}

func (s *Service) runLockedOperation(ctx context.Context, input ExecuteInput, work func(context.Context) ([]byte, error)) (Outcome, error) {
	scope := input.TenantID + ":" + input.Scope + ":" + input.Key
	stored, isFound, err := s.records.LockRecord(ctx, scope)
	if err != nil {
		return Outcome{}, fmt.Errorf("locking idempotency record: %w", err)
	}
	now := s.clock.Now()
	if isFound && now.Sub(stored.CompletedAt) <= recordLifetime {
		return replay(stored, input.Fingerprint)
	}
	snapshot, err := work(ctx)
	if err != nil {
		return Outcome{}, err
	}
	record := Record{Scope: scope, Fingerprint: input.Fingerprint, Snapshot: snapshot, CompletedAt: now}
	if err := s.records.SaveRecord(ctx, record); err != nil {
		return Outcome{}, fmt.Errorf("saving idempotency record: %w", err)
	}
	return Outcome{Snapshot: snapshot}, nil
}

func replay(stored Record, fingerprint string) (Outcome, error) {
	if stored.Fingerprint != fingerprint {
		return Outcome{}, ErrKeyReused
	}
	return Outcome{Snapshot: stored.Snapshot, IsReplay: true}, nil
}

func (s *Service) PurgeExpired(ctx context.Context) (int, error) {
	cutoff := s.clock.Now().Add(-recordLifetime)
	total := 0
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		deleted, err := s.records.DeleteExpired(ctx, cutoff, purgeBatchSize)
		if err != nil {
			return total, fmt.Errorf("deleting expired idempotency records: %w", err)
		}
		total += deleted
		if deleted < purgeBatchSize {
			return total, nil
		}
	}
}
