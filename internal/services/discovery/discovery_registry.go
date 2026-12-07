package discovery

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var (
	ErrForbidden     = errors.New("forbidden")
	ErrTargetExists  = errors.New("target already exists")
	ErrInvalidFilter = errors.New("invalid target filter")
)

type Registry struct {
	catalog   Catalog
	publisher TargetPublisher
	clock     Clock
}

func NewRegistry(catalog Catalog, publisher TargetPublisher, clock Clock) *Registry {
	return &Registry{catalog: catalog, publisher: publisher, clock: clock}
}

func (r *Registry) ListTargets(ctx context.Context, requester actor.Actor, filter TargetFilter) ([]target.Target, error) {
	if err := authorize(ctx, requester, tenant.PermissionReadSignals); err != nil {
		return nil, err
	}
	if err := filter.validate(); err != nil {
		return nil, err
	}
	listed := slices.DeleteFunc(r.catalog.ListTargets(), func(known target.Target) bool { return !filter.matches(known) })
	slices.SortStableFunc(listed, func(left, right target.Target) int {
		return right.Health().ConsecutiveFailures - left.Health().ConsecutiveFailures
	})
	return listed, nil
}

func (r *Registry) CreateTarget(ctx context.Context, requester actor.Actor, input TargetInput) (target.Target, error) {
	if err := authorize(ctx, requester, tenant.PermissionManageTargets); err != nil {
		return target.Target{}, err
	}
	created, err := target.NewTarget(input.Format, input.Reference, target.OriginConfigured)
	if err != nil {
		return target.Target{}, err
	}
	if r.catalog.IsKnown(created.Key()) {
		return target.Target{}, ErrTargetExists
	}
	return created, r.publish(ctx, created)
}

func (r *Registry) ChangeTargetState(ctx context.Context, requester actor.Actor, input StateInput) (target.Target, error) {
	if err := authorize(ctx, requester, tenant.PermissionManageTargets); err != nil {
		return target.Target{}, err
	}
	changed, isKnown := r.catalog.FindTarget(target.BuildKey(input.Format, input.Reference))
	if !isKnown {
		return target.Target{}, ErrUnknownTarget
	}
	if err := applyState(&changed, input.State, r.clock); err != nil {
		return target.Target{}, err
	}
	return changed, r.publish(ctx, changed)
}

func (r *Registry) publish(ctx context.Context, changed target.Target) error {
	if err := r.publisher.PublishTargets(ctx, []target.Target{changed}); err != nil {
		return fmt.Errorf("publishing target change: %w", err)
	}
	return nil
}

func applyState(changed *target.Target, state string, clock Clock) error {
	switch state {
	case target.StatePaused:
		return changed.Pause(clock.Now())
	case target.StateActive:
		return changed.Activate(clock.Now())
	}
	return target.ErrInvalidTargetTransition
}

func authorize(ctx context.Context, requester actor.Actor, permission string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !requester.IsAllowed(permission) {
		return ErrForbidden
	}
	return nil
}

func (f TargetFilter) validate() error {
	if f.State != "" && !slices.Contains(target.States(), f.State) {
		return ErrInvalidFilter
	}
	if f.Origin != "" && !slices.Contains(target.Origins(), f.Origin) {
		return ErrInvalidFilter
	}
	return nil
}

func (f TargetFilter) matches(known target.Target) bool {
	return (f.State == "" || known.State() == f.State) && (f.Origin == "" || known.Origin() == f.Origin)
}
