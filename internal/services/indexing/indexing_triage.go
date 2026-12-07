package indexing

import (
	"context"
	"fmt"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

func (s *Service) ChangeStatus(ctx context.Context, change StatusChange) error {
	if err := validateTenant(ctx, change.TenantID); err != nil {
		return err
	}
	if err := signal.ValidateTriageStatus(change.Status); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, change.TenantID, func(ctx context.Context) error {
		isFound, updateError := s.signals.UpdateStatus(ctx, change)
		if updateError != nil {
			return updateError
		}
		if !isFound {
			return ErrSignalNotFound
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("changing signal status: %w", err)
	}
	return nil
}
