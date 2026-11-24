package live

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

const maximumWatchesPerSubscription = 50

var (
	ErrForbidden            = errors.New("forbidden")
	ErrWatchNotFound        = errors.New("watch not found")
	ErrTooManyWatches       = errors.New("too many watches in one subscription")
	ErrTooManySubscriptions = errors.New("too many live subscriptions for the tenant")
	ErrSlowConsumer         = errors.New("live subscriber too slow")
)

type Subscription interface {
	Events() <-chan []byte
	Done() <-chan struct{}
	Err() error
	WatchIDs() []string
	TrySend(payload []byte) bool
}

type SubscriptionHub interface {
	AddSubscription(request SubscriptionRequest) (Subscription, error)
	ListSubscriptions(tenantID string) []Subscription
	RemoveSubscription(subscription Subscription)
}

type WatchFinder interface {
	FindWatch(ctx context.Context, tenantID, id string) (watch.Watch, bool, error)
}

type Service struct {
	hub              SubscriptionHub
	watches          WatchFinder
	maximumPerTenant int
}

func NewService(hub SubscriptionHub, watches WatchFinder, maximumPerTenant int) *Service {
	return &Service{hub: hub, watches: watches, maximumPerTenant: maximumPerTenant}
}

func (s *Service) Subscribe(ctx context.Context, requester actor.Actor, input SubscribeInput) (Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !requester.IsAllowed(tenant.PermissionReadSignals) {
		return nil, ErrForbidden
	}
	if len(input.WatchIDs) > maximumWatchesPerSubscription {
		return nil, ErrTooManyWatches
	}
	if err := s.validateWatches(ctx, requester.TenantID(), input.WatchIDs); err != nil {
		return nil, err
	}
	request := SubscriptionRequest{TenantID: requester.TenantID(), WatchIDs: slices.Clone(input.WatchIDs), MaximumPerTenant: s.maximumPerTenant}
	subscription, err := s.hub.AddSubscription(request)
	if err != nil {
		return nil, fmt.Errorf("adding live subscription: %w", err)
	}
	return subscription, nil
}

func (s *Service) validateWatches(ctx context.Context, tenantID string, watchIDs []string) error {
	for _, watchID := range watchIDs {
		_, isFound, err := s.watches.FindWatch(ctx, tenantID, watchID)
		if err != nil {
			return fmt.Errorf("finding watch: %w", err)
		}
		if !isFound {
			return ErrWatchNotFound
		}
	}
	return nil
}

func (s *Service) Broadcast(event Event) {
	for _, subscription := range s.hub.ListSubscriptions(event.TenantID) {
		if isInterested(subscription.WatchIDs(), event.WatchIDs) {
			subscription.TrySend(event.Payload)
		}
	}
}

func isInterested(filter, eventWatchIDs []string) bool {
	if len(filter) == 0 {
		return true
	}
	return slices.ContainsFunc(eventWatchIDs, func(watchID string) bool { return slices.Contains(filter, watchID) })
}

func (s *Service) Unsubscribe(subscription Subscription) {
	s.hub.RemoveSubscription(subscription)
}
