package outbox

import (
	"context"
	"errors"
	"slices"
	"testing"
)

var (
	errStore      = errors.New("store failed")
	errLeadership = errors.New("leadership release failed")
)

type outboxFakes struct {
	pending          []OutboxEvent
	leadership       []bool
	claims           int
	published        []int64
	deleted          []int64
	waits            int
	leadershipError  error
	claimError       error
	publishError     error
	deleteError      error
	cancelAfterWaits int
	cancel           context.CancelFunc
	releases         int
	releaseError     error
}

func newEvents(ids ...int64) []OutboxEvent {
	events := make([]OutboxEvent, 0, len(ids))
	for _, id := range ids {
		events = append(events, OutboxEvent{ID: id, Topic: "radar.watches", Key: "t1:w1"})
	}
	return events
}

func (o *outboxFakes) AcquireLeadership(context.Context) (bool, error) {
	if len(o.leadership) == 0 {
		return true, o.leadershipError
	}
	isLeader := o.leadership[0]
	o.leadership = o.leadership[1:]
	return isLeader, o.leadershipError
}

func (o *outboxFakes) ReleaseLeadership(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	o.releases++
	return o.releaseError
}

func (o *outboxFakes) ClaimEvents(_ context.Context, limit int) ([]OutboxEvent, error) {
	o.claims++
	if o.claimError != nil {
		return nil, o.claimError
	}
	claimed := o.pending[:min(limit, len(o.pending))]
	return slices.Clone(claimed), nil
}

func (o *outboxFakes) PublishEvents(_ context.Context, events []OutboxEvent) error {
	if o.publishError != nil {
		return o.publishError
	}
	for _, event := range events {
		o.published = append(o.published, event.ID)
	}
	return nil
}

func (o *outboxFakes) DeleteEvents(_ context.Context, ids []int64) error {
	if o.deleteError != nil {
		return o.deleteError
	}
	o.deleted = append(o.deleted, ids...)
	o.pending = o.pending[len(ids):]
	return nil
}

func (o *outboxFakes) WaitForEvents(ctx context.Context) error {
	o.waits++
	if o.waits >= o.cancelAfterWaits {
		o.cancel()
	}
	return ctx.Err()
}

func newService(fakes *outboxFakes) *Service {
	return NewService(fakes, fakes)
}

func TestService_RelayBatch_Cases(t *testing.T) {
	cases := []struct {
		name         string
		pending      []OutboxEvent
		publishError error
		deleteError  error
		relayed      int
		published    []int64
		deleted      []int64
		err          error
	}{
		{name: "three events", pending: newEvents(1, 2, 3), relayed: 3, published: []int64{1, 2, 3}, deleted: []int64{1, 2, 3}},
		{name: "none"},
		{name: "publish fails", pending: newEvents(1, 2), publishError: errStore, err: errStore},
		{name: "delete fails", pending: newEvents(1), deleteError: errStore, published: []int64{1}, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := &outboxFakes{pending: testCase.pending, publishError: testCase.publishError, deleteError: testCase.deleteError}
			relayed, err := newService(fakes).RelayBatch(context.Background())
			if !errors.Is(err, testCase.err) || relayed != testCase.relayed {
				t.Fatalf("relayed = %d, error = %v", relayed, err)
			}
			if !slices.Equal(fakes.published, testCase.published) || !slices.Equal(fakes.deleted, testCase.deleted) {
				t.Fatalf("published = %v, deleted = %v", fakes.published, fakes.deleted)
			}
		})
	}
}

func TestService_RelayBatch_ClaimsAtMostOneBatch(t *testing.T) {
	ids := make([]int64, batchSize+1)
	for index := range ids {
		ids[index] = int64(index + 1)
	}
	fakes := &outboxFakes{pending: newEvents(ids...)}
	if relayed, err := newService(fakes).RelayBatch(context.Background()); err != nil || relayed != batchSize || len(fakes.pending) != 1 {
		t.Fatalf("relayed = %d, error = %v, pending = %d", relayed, err, len(fakes.pending))
	}
}

func TestService_RelayBatch_StoreFailures(t *testing.T) {
	for _, fakes := range []*outboxFakes{{leadershipError: errStore}, {claimError: errStore}} {
		if _, err := newService(fakes).RelayBatch(context.Background()); !errors.Is(err, errStore) || len(fakes.published) != 0 {
			t.Fatalf("error = %v, published = %v", err, fakes.published)
		}
	}
}

func TestService_RelayBatch_LostLeadership(t *testing.T) {
	fakes := &outboxFakes{pending: newEvents(1), leadership: []bool{false}}
	relayed, err := newService(fakes).RelayBatch(context.Background())
	if err != nil || relayed != 0 || fakes.claims != 0 || len(fakes.published) != 0 {
		t.Fatalf("relayed = %d, claims = %d, error = %v", relayed, fakes.claims, err)
	}
}

func TestService_RelayEvents_WaitsForLeadership(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fakes := &outboxFakes{pending: newEvents(1, 2), leadership: []bool{false, false, true}, cancelAfterWaits: 3, cancel: cancel}
	err := newService(fakes).RelayEvents(ctx)
	if !errors.Is(err, context.Canceled) || !slices.Equal(fakes.published, []int64{1, 2}) || fakes.claims != 2 || fakes.waits != 3 {
		t.Fatalf("error = %v, published = %v, claims = %d, waits = %d", err, fakes.published, fakes.claims, fakes.waits)
	}
}

func TestService_RelayEvents_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fakes := &outboxFakes{cancelAfterWaits: 1, cancel: cancel}
	if err := newService(fakes).RelayEvents(ctx); !errors.Is(err, context.Canceled) || fakes.waits != 1 || fakes.releases != 1 {
		t.Fatalf("error = %v, waits = %d, releases = %d", err, fakes.waits, fakes.releases)
	}
}

func TestService_RelayEvents_ReportsReleaseFailure(t *testing.T) {
	fakes := &outboxFakes{pending: newEvents(1), publishError: errStore, releaseError: errLeadership}
	err := newService(fakes).RelayEvents(context.Background())
	if !errors.Is(err, errStore) || !errors.Is(err, errLeadership) {
		t.Fatalf("error = %v, want both the relay and the release failure", err)
	}
}

func TestService_RelayEvents_StopsOnFailure(t *testing.T) {
	fakes := &outboxFakes{pending: newEvents(1), publishError: errStore}
	if err := newService(fakes).RelayEvents(context.Background()); !errors.Is(err, errStore) || fakes.waits != 0 {
		t.Fatalf("error = %v, waits = %d", err, fakes.waits)
	}
}

func TestService_RelayBatch_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fakes := &outboxFakes{pending: newEvents(1)}
	if _, err := newService(fakes).RelayBatch(ctx); !errors.Is(err, context.Canceled) || fakes.claims != 0 {
		t.Fatalf("error = %v, claims = %d", err, fakes.claims)
	}
}
