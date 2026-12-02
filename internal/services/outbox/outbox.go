package outbox

import (
	"context"
	"errors"
	"fmt"
)

const batchSize = 500

type OutboxStore interface {
	AcquireLeadership(ctx context.Context) (bool, error)
	ReleaseLeadership(ctx context.Context) error
	ClaimEvents(ctx context.Context, limit int) ([]OutboxEvent, error)
	DeleteEvents(ctx context.Context, ids []int64) error
	WaitForEvents(ctx context.Context) error
}

type EventPublisher interface {
	PublishEvents(ctx context.Context, events []OutboxEvent) error
}

type Service struct {
	store     OutboxStore
	publisher EventPublisher
}

func NewService(store OutboxStore, publisher EventPublisher) *Service {
	return &Service{store: store, publisher: publisher}
}

func (s *Service) RelayEvents(ctx context.Context) error {
	err := s.relayUntilStopped(ctx)
	if released := s.store.ReleaseLeadership(context.WithoutCancel(ctx)); released != nil {
		return errors.Join(err, fmt.Errorf("releasing outbox leadership: %w", released))
	}
	return err
}

func (s *Service) relayUntilStopped(ctx context.Context) error {
	for {
		relayed, err := s.RelayBatch(ctx)
		if err != nil {
			return err
		}
		if relayed > 0 {
			continue
		}
		if err := s.store.WaitForEvents(ctx); err != nil {
			return err
		}
	}
}

func (s *Service) RelayBatch(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	isLeader, err := s.store.AcquireLeadership(ctx)
	if err != nil {
		return 0, fmt.Errorf("acquiring outbox leadership: %w", err)
	}
	if !isLeader {
		return 0, nil
	}
	events, err := s.store.ClaimEvents(ctx, batchSize)
	if err != nil {
		return 0, fmt.Errorf("claiming outbox events: %w", err)
	}
	if len(events) == 0 {
		return 0, nil
	}
	if err := s.publisher.PublishEvents(ctx, events); err != nil {
		return 0, fmt.Errorf("publishing outbox events: %w", err)
	}
	if err := s.store.DeleteEvents(ctx, collectIDs(events)); err != nil {
		return 0, fmt.Errorf("deleting outbox events: %w", err)
	}
	return len(events), nil
}

func collectIDs(events []OutboxEvent) []int64 {
	ids := make([]int64, 0, len(events))
	for _, event := range events {
		ids = append(ids, event.ID)
	}
	return ids
}
