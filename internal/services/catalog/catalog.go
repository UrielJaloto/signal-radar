package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var (
	ErrForbidden         = errors.New("forbidden")
	ErrWatchNotFound     = errors.New("watch not found")
	ErrWatchLimitReached = errors.New("watch limit reached")
)

type WatchRepository interface {
	SaveWatch(ctx context.Context, saved watch.Watch) error
	FindWatch(ctx context.Context, tenantID, id string) (watch.Watch, bool, error)
	ListWatches(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]watch.Watch, page.Cursor, error)
	CountWatches(ctx context.Context, tenantID string) (int, error)
	DeleteWatch(ctx context.Context, tenantID, id string) error
}

type AuditRecorder interface {
	RecordEntry(ctx context.Context, entry audit.Entry) error
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
	LockTenant(ctx context.Context) error
}

type Stamper interface {
	GenerateID() string
	Now() time.Time
}

type WatchChangePublisher interface {
	PublishWatchChange(ctx context.Context, change WatchChange) error
}

type Service struct {
	watches     WatchRepository
	auditor     AuditRecorder
	transaction Transaction
	stamper     Stamper
	publisher   WatchChangePublisher
}

func NewService(watches WatchRepository, auditor AuditRecorder, transaction Transaction, stamper Stamper, publisher WatchChangePublisher) *Service {
	return &Service{watches: watches, auditor: auditor, transaction: transaction, stamper: stamper, publisher: publisher}
}

func (s *Service) CreateWatch(ctx context.Context, requester actor.Actor, input CreateWatchInput) (WatchOutput, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteWatches); err != nil {
		return WatchOutput{}, err
	}
	created, err := watch.NewWatch(watch.WatchInput{
		ID: s.stamper.GenerateID(), TenantID: requester.TenantID(), Name: input.Name, QueryText: input.Query,
		Sources: input.Sources, Languages: input.Languages, IsEnabled: input.IsEnabled, CreatedAt: s.stamper.Now(),
	})
	if err != nil {
		return WatchOutput{}, err
	}
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		if err := s.validateCapacity(ctx, requester.TenantID()); err != nil {
			return err
		}
		return s.saveChange(ctx, requester, created, audit.ActionWatchCreated)
	})
	if err != nil {
		return WatchOutput{}, fmt.Errorf("creating watch: %w", err)
	}
	return toWatchOutput(created), nil
}

func (s *Service) validateCapacity(ctx context.Context, tenantID string) error {
	if err := s.transaction.LockTenant(ctx); err != nil {
		return fmt.Errorf("locking tenant: %w", err)
	}
	count, err := s.watches.CountWatches(ctx, tenantID)
	if err != nil {
		return fmt.Errorf("counting watches: %w", err)
	}
	if count >= watch.MaximumWatchesPerTenant {
		return ErrWatchLimitReached
	}
	return nil
}

func (s *Service) UpdateWatch(ctx context.Context, requester actor.Actor, input UpdateWatchInput) (WatchOutput, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteWatches); err != nil {
		return WatchOutput{}, err
	}
	var updated watch.Watch
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		current, err := s.findWatch(ctx, requester.TenantID(), input.ID)
		if err != nil {
			return err
		}
		if err := applyUpdate(&current, input, s.stamper.Now()); err != nil {
			return err
		}
		updated = current
		return s.saveChange(ctx, requester, current, audit.ActionWatchUpdated)
	})
	if err != nil {
		return WatchOutput{}, fmt.Errorf("updating watch: %w", err)
	}
	return toWatchOutput(updated), nil
}

func applyUpdate(target *watch.Watch, input UpdateWatchInput, at time.Time) error {
	changes := []func() error{
		func() error {
			return applyOptional(input.Name, func(name string) error { return target.Rename(name, at) })
		},
		func() error {
			return applyOptional(input.Query, func(query string) error { return target.ChangeQuery(query, at) })
		},
		func() error {
			return applyOptional(input.Sources, func(sources []string) error { return target.ChangeSources(sources, at) })
		},
		func() error {
			return applyOptional(input.Languages, func(languages []string) error { return target.ChangeLanguages(languages, at) })
		},
		func() error {
			return applyOptional(input.IsEnabled, func(isEnabled bool) error { return applyEnabled(target, isEnabled, at) })
		},
	}
	for _, change := range changes {
		if err := change(); err != nil {
			return err
		}
	}
	return nil
}

func applyOptional[T any](value *T, change func(T) error) error {
	if value == nil {
		return nil
	}
	return change(*value)
}

func applyEnabled(target *watch.Watch, isEnabled bool, at time.Time) error {
	if isEnabled {
		target.Enable(at)
		return nil
	}
	target.Disable(at)
	return nil
}

func (s *Service) DeleteWatch(ctx context.Context, requester actor.Actor, watchID string) error {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteWatches); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		current, err := s.findWatch(ctx, requester.TenantID(), watchID)
		if err != nil {
			return err
		}
		if err := s.watches.DeleteWatch(ctx, requester.TenantID(), watchID); err != nil {
			return fmt.Errorf("deleting watch: %w", err)
		}
		if err := s.recordEntry(ctx, requester, audit.ActionWatchDeleted, watchID); err != nil {
			return err
		}
		return s.publish(ctx, WatchChange{TenantID: requester.TenantID(), WatchID: watchID, IsDeleted: true, Watch: toWatchOutput(current)})
	})
	if err != nil {
		return fmt.Errorf("deleting watch: %w", err)
	}
	return nil
}

func (s *Service) FindWatch(ctx context.Context, requester actor.Actor, watchID string) (WatchOutput, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadWatches); err != nil {
		return WatchOutput{}, err
	}
	var found watch.Watch
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		var findError error
		found, findError = s.findWatch(ctx, requester.TenantID(), watchID)
		return findError
	})
	if err != nil {
		return WatchOutput{}, fmt.Errorf("finding watch: %w", err)
	}
	return toWatchOutput(found), nil
}

func (s *Service) ListWatches(ctx context.Context, requester actor.Actor, input PageInput) (WatchPage, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadWatches); err != nil {
		return WatchPage{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return WatchPage{}, err
	}
	var listed []watch.Watch
	var next page.Cursor
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		var listError error
		listed, next, listError = s.watches.ListWatches(ctx, requester.TenantID(), cursor, limit)
		return listError
	})
	if err != nil {
		return WatchPage{}, fmt.Errorf("listing watches: %w", err)
	}
	return toWatchPage(listed, next), nil
}

func (s *Service) findWatch(ctx context.Context, tenantID, watchID string) (watch.Watch, error) {
	found, isFound, err := s.watches.FindWatch(ctx, tenantID, watchID)
	if err != nil {
		return watch.Watch{}, fmt.Errorf("finding watch: %w", err)
	}
	if !isFound {
		return watch.Watch{}, ErrWatchNotFound
	}
	return found, nil
}

func (s *Service) saveChange(ctx context.Context, requester actor.Actor, saved watch.Watch, action string) error {
	if err := s.watches.SaveWatch(ctx, saved); err != nil {
		return fmt.Errorf("saving watch: %w", err)
	}
	if err := s.recordEntry(ctx, requester, action, saved.ID()); err != nil {
		return err
	}
	return s.publish(ctx, WatchChange{TenantID: saved.TenantID(), WatchID: saved.ID(), Watch: toWatchOutput(saved)})
}

func (s *Service) publish(ctx context.Context, change WatchChange) error {
	if err := s.publisher.PublishWatchChange(ctx, change); err != nil {
		return fmt.Errorf("publishing watch change: %w", err)
	}
	return nil
}

func (s *Service) recordEntry(ctx context.Context, requester actor.Actor, action, resourceID string) error {
	entry, err := audit.NewEntry(audit.EntryInput{
		ID: s.stamper.GenerateID(), TenantID: requester.TenantID(), ActorID: requester.FormatActorID(), Action: action,
		ResourceID: resourceID, RequestID: requester.RequestID(), ClientAddress: requester.ClientAddress(),
		OccurredAt: s.stamper.Now(),
	})
	if err != nil {
		return err
	}
	if err := s.auditor.RecordEntry(ctx, entry); err != nil {
		return fmt.Errorf("recording audit entry: %w", err)
	}
	return nil
}

func authorizeRequester(ctx context.Context, requester actor.Actor, permission string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !requester.IsAllowed(permission) {
		return ErrForbidden
	}
	return nil
}
