package state

import (
	"slices"
	"sync"

	"github.com/UrielJaloto/signal-radar/internal/services/live"
)

const subscriptionBuffer = 256

type subscription struct {
	tenantID string
	watchIDs []string
	events   chan []byte
	done     chan struct{}
	once     sync.Once
	mutex    sync.Mutex
	err      error
}

type SubscriptionHub struct {
	mutex    sync.Mutex
	byTenant map[string]map[*subscription]struct{}
}

func NewSubscriptionHub() *SubscriptionHub {
	return &SubscriptionHub{byTenant: map[string]map[*subscription]struct{}{}}
}

func (h *SubscriptionHub) AddSubscription(request live.SubscriptionRequest) (live.Subscription, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	tenant := h.byTenant[request.TenantID]
	if request.MaximumPerTenant > 0 && len(tenant) >= request.MaximumPerTenant {
		return nil, live.ErrTooManySubscriptions
	}
	if tenant == nil {
		tenant = map[*subscription]struct{}{}
		h.byTenant[request.TenantID] = tenant
	}
	added := &subscription{
		tenantID: request.TenantID, watchIDs: slices.Clone(request.WatchIDs),
		events: make(chan []byte, subscriptionBuffer), done: make(chan struct{}),
	}
	tenant[added] = struct{}{}
	return added, nil
}

func (h *SubscriptionHub) ListSubscriptions(tenantID string) []live.Subscription {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	subscriptions := make([]live.Subscription, 0, len(h.byTenant[tenantID]))
	for listed := range h.byTenant[tenantID] {
		subscriptions = append(subscriptions, listed)
	}
	return subscriptions
}

func (h *SubscriptionHub) RemoveSubscription(removed live.Subscription) {
	held, isHeld := removed.(*subscription)
	if !isHeld {
		return
	}
	h.mutex.Lock()
	delete(h.byTenant[held.tenantID], held)
	if len(h.byTenant[held.tenantID]) == 0 {
		delete(h.byTenant, held.tenantID)
	}
	h.mutex.Unlock()
	held.finish(nil)
}

func (s *subscription) Events() <-chan []byte {
	return s.events
}

func (s *subscription) Done() <-chan struct{} {
	return s.done
}

func (s *subscription) Err() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.err
}

func (s *subscription) WatchIDs() []string {
	return slices.Clone(s.watchIDs)
}

func (s *subscription) TrySend(payload []byte) bool {
	select {
	case <-s.done:
		return false
	default:
	}
	select {
	case s.events <- payload:
		return true
	default:
		s.finish(live.ErrSlowConsumer)
		return false
	}
}

func (s *subscription) finish(cause error) {
	s.once.Do(func() {
		s.mutex.Lock()
		s.err = cause
		s.mutex.Unlock()
		close(s.done)
	})
}
