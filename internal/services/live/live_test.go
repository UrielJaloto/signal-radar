package live

import (
	"context"
	"errors"
	"net/netip"
	"strconv"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var (
	clientAddress = netip.MustParseAddr("203.0.113.7")
	errStore      = errors.New("store failed")
)

type fakeSubscription struct {
	watchIDs   []string
	received   [][]byte
	isAccepted bool
}

func (f *fakeSubscription) Events() <-chan []byte { return nil }
func (f *fakeSubscription) Done() <-chan struct{} { return nil }
func (f *fakeSubscription) Err() error            { return nil }
func (f *fakeSubscription) WatchIDs() []string    { return f.watchIDs }
func (f *fakeSubscription) TrySend(payload []byte) bool {
	if !f.isAccepted {
		return false
	}
	f.received = append(f.received, payload)
	return true
}

type fakeHub struct {
	subscriptions map[string][]*fakeSubscription
	removed       []Subscription
	lastRequest   SubscriptionRequest
}

func newFakeHub() *fakeHub {
	return &fakeHub{subscriptions: map[string][]*fakeSubscription{}}
}

func (f *fakeHub) AddSubscription(request SubscriptionRequest) (Subscription, error) {
	f.lastRequest = request
	if len(f.subscriptions[request.TenantID]) >= request.MaximumPerTenant {
		return nil, ErrTooManySubscriptions
	}
	return f.add(request.TenantID, request.WatchIDs, true), nil
}

func (f *fakeHub) add(tenantID string, watchIDs []string, isAccepted bool) *fakeSubscription {
	subscription := &fakeSubscription{watchIDs: watchIDs, isAccepted: isAccepted}
	f.subscriptions[tenantID] = append(f.subscriptions[tenantID], subscription)
	return subscription
}

func (f *fakeHub) ListSubscriptions(tenantID string) []Subscription {
	listed := []Subscription{}
	for _, subscription := range f.subscriptions[tenantID] {
		listed = append(listed, subscription)
	}
	return listed
}

func (f *fakeHub) RemoveSubscription(subscription Subscription) {
	f.removed = append(f.removed, subscription)
}

type watchOwners struct {
	owners    map[string]string
	findError error
}

func (w watchOwners) FindWatch(_ context.Context, tenantID, id string) (watch.Watch, bool, error) {
	return watch.Watch{}, w.owners[id] == tenantID, w.findError
}

func newOwners() watchOwners {
	return watchOwners{owners: map[string]string{"w1": "t1", "w2": "t1", "w3": "t1", "b1": "t2"}}
}

func userActor(t *testing.T, role string) actor.Actor {
	t.Helper()
	requester, err := actor.NewUserActor(actor.UserInput{TenantID: "t1", UserID: "u1", Role: role, RequestID: "r1", ClientAddress: clientAddress})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func keyActor(t *testing.T, scope string) actor.Actor {
	t.Helper()
	requester, err := actor.NewKeyActor(actor.KeyInput{TenantID: "t1", APIKeyID: "k1", RequestID: "r1", Scopes: []string{scope}})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func TestService_Broadcast_TenantIsolation(t *testing.T) {
	hub := newFakeHub()
	tenantA, tenantB := hub.add("t1", nil, true), hub.add("t2", nil, true)
	NewService(hub, newOwners(), 10).Broadcast(Event{TenantID: "t1", WatchIDs: []string{"w1"}, Payload: []byte("a")})
	if len(tenantA.received) != 1 || len(tenantB.received) != 0 {
		t.Fatalf("a = %d, b = %d", len(tenantA.received), len(tenantB.received))
	}
}

func TestService_Broadcast_WatchFilter(t *testing.T) {
	hub := newFakeHub()
	filtered := hub.add("t1", []string{"w1"}, true)
	service := NewService(hub, newOwners(), 10)
	service.Broadcast(Event{TenantID: "t1", WatchIDs: []string{"w2"}, Payload: []byte("first")})
	service.Broadcast(Event{TenantID: "t1", WatchIDs: []string{"w1", "w3"}, Payload: []byte("second")})
	if len(filtered.received) != 1 || string(filtered.received[0]) != "second" {
		t.Fatalf("received = %q", filtered.received)
	}
}

func TestService_Broadcast_SlowSubscriberSkipped(t *testing.T) {
	hub := newFakeHub()
	slow, healthy := hub.add("t1", nil, false), hub.add("t1", nil, true)
	NewService(hub, newOwners(), 10).Broadcast(Event{TenantID: "t1", Payload: []byte("a")})
	if len(slow.received) != 0 || len(healthy.received) != 1 {
		t.Fatalf("slow = %d, healthy = %d", len(slow.received), len(healthy.received))
	}
}

func TestService_Subscribe_Cases(t *testing.T) {
	tooMany := make([]string, maximumWatchesPerSubscription+1)
	for index := range tooMany {
		tooMany[index] = "w" + strconv.Itoa(index)
	}
	cases := []struct {
		name      string
		requester func(t *testing.T) actor.Actor
		watchIDs  []string
		existing  int
		findError error
		err       error
	}{
		{name: "viewer valid", requester: func(t *testing.T) actor.Actor { return userActor(t, tenant.RoleViewer) }, watchIDs: []string{"w1", "w2"}},
		{name: "key without signals read", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadAlerts) }, err: ErrForbidden},
		{name: "watch of another tenant", requester: func(t *testing.T) actor.Actor { return userActor(t, tenant.RoleViewer) }, watchIDs: []string{"w1", "b1"}, err: ErrWatchNotFound},
		{name: "51 ids", requester: func(t *testing.T) actor.Actor { return userActor(t, tenant.RoleViewer) }, watchIDs: tooMany, err: ErrTooManyWatches},
		{name: "hub full", requester: func(t *testing.T) actor.Actor { return userActor(t, tenant.RoleViewer) }, existing: 2, err: ErrTooManySubscriptions},
		{name: "finder down", requester: func(t *testing.T) actor.Actor { return userActor(t, tenant.RoleViewer) }, watchIDs: []string{"w1"}, findError: errStore, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			hub := newFakeHub()
			for range testCase.existing {
				hub.add("t1", nil, true)
			}
			owners := newOwners()
			owners.findError = testCase.findError
			subscription, err := NewService(hub, owners, 2).Subscribe(context.Background(), testCase.requester(t), SubscribeInput{WatchIDs: testCase.watchIDs})
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (subscription == nil || hub.lastRequest.TenantID != "t1" || hub.lastRequest.MaximumPerTenant != 2) {
				t.Fatalf("request = %+v", hub.lastRequest)
			}
		})
	}
}

func TestService_Subscribe_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewService(newFakeHub(), newOwners(), 2).Subscribe(ctx, userActor(t, tenant.RoleViewer), SubscribeInput{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want %v", err, context.Canceled)
	}
}

func TestService_Unsubscribe_RemovesFromHub(t *testing.T) {
	hub := newFakeHub()
	subscription := hub.add("t1", nil, true)
	NewService(hub, newOwners(), 2).Unsubscribe(subscription)
	if len(hub.removed) != 1 || hub.removed[0] != subscription {
		t.Fatalf("removed = %v", hub.removed)
	}
}
