package idempotency

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"
)

var (
	now      = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	errStore = errors.New("store failed")
	errWork  = errors.New("work failed")
)

type recordStore struct {
	records       map[string]Record
	runs          int
	isInRun       bool
	operations    []string
	lockError     error
	saveError     error
	deleteBatches []int
	deleteError   error
	cutoffs       []time.Time
}

func newRecordStore() *recordStore {
	return &recordStore{records: map[string]Record{}}
}

func (r *recordStore) LockRecord(_ context.Context, scope string) (Record, bool, error) {
	r.trace("lock")
	if r.lockError != nil {
		return Record{}, false, r.lockError
	}
	stored, isFound := r.records[scope]
	return stored, isFound, nil
}

func (r *recordStore) SaveRecord(_ context.Context, record Record) error {
	r.trace("save")
	if r.saveError != nil {
		return r.saveError
	}
	r.records[record.Scope] = record
	return nil
}

func (r *recordStore) DeleteExpired(_ context.Context, before time.Time, limit int) (int, error) {
	r.cutoffs = append(r.cutoffs, before)
	if r.deleteError != nil {
		return 0, r.deleteError
	}
	deleted := r.deleteBatches[0]
	r.deleteBatches = r.deleteBatches[1:]
	if deleted > limit {
		return limit, nil
	}
	return deleted, nil
}

func (r *recordStore) Run(ctx context.Context, _ string, work func(context.Context) error) error {
	r.runs++
	r.isInRun = true
	defer func() { r.isInRun = false }()
	saved := maps.Clone(r.records)
	if err := work(ctx); err != nil {
		r.records = saved
		return err
	}
	return nil
}

func (r *recordStore) trace(operation string) {
	if r.isInRun {
		operation += " in run"
	}
	r.operations = append(r.operations, operation)
}

type fixedClock struct{ at time.Time }

func (f fixedClock) Now() time.Time { return f.at }

func newService(store *recordStore) *Service {
	return NewService(store, store, fixedClock{at: now})
}

func validInput(fingerprint string) ExecuteInput {
	return ExecuteInput{TenantID: "t1", Scope: "POST /v1/watches", Key: "key_1-A", Fingerprint: fingerprint}
}

func countingWork(calls *int, err error) func(context.Context) ([]byte, error) {
	return func(context.Context) ([]byte, error) {
		*calls++
		return []byte("snapshot"), err
	}
}

func TestService_Execute_Cases(t *testing.T) {
	store := newRecordStore()
	service := newService(store)
	calls := 0
	first, err := service.Execute(context.Background(), validInput("f1"), countingWork(&calls, nil))
	if err != nil || first.IsReplay || string(first.Snapshot) != "snapshot" || calls != 1 || len(store.records) != 1 {
		t.Fatalf("outcome = %+v, error = %v, calls = %d", first, err, calls)
	}
	replayed, err := service.Execute(context.Background(), validInput("f1"), countingWork(&calls, nil))
	if err != nil || !replayed.IsReplay || string(replayed.Snapshot) != "snapshot" || calls != 1 {
		t.Fatalf("outcome = %+v, error = %v, calls = %d", replayed, err, calls)
	}
	if _, err := service.Execute(context.Background(), validInput("f2"), countingWork(&calls, nil)); !errors.Is(err, ErrKeyReused) || calls != 1 {
		t.Fatalf("error = %v, want %v", err, ErrKeyReused)
	}
	invalid := validInput("f1")
	invalid.Key = "a b"
	if _, err := service.Execute(context.Background(), invalid, countingWork(&calls, nil)); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidKey)
	}
}

func TestService_Execute_WorkFailsThenRetry(t *testing.T) {
	store := newRecordStore()
	service := newService(store)
	calls := 0
	if _, err := service.Execute(context.Background(), validInput("f1"), countingWork(&calls, errWork)); !errors.Is(err, errWork) || len(store.records) != 0 {
		t.Fatalf("error = %v, records = %d", err, len(store.records))
	}
	if outcome, err := service.Execute(context.Background(), validInput("f1"), countingWork(&calls, nil)); err != nil || outcome.IsReplay || calls != 2 {
		t.Fatalf("outcome = %+v, error = %v, calls = %d", outcome, err, calls)
	}
}

func TestService_Execute_OneTransaction(t *testing.T) {
	store := newRecordStore()
	calls := 0
	work := func(ctx context.Context) ([]byte, error) {
		store.trace("work")
		return countingWork(&calls, nil)(ctx)
	}
	if _, err := newService(store).Execute(context.Background(), validInput("f1"), work); err != nil {
		t.Fatal(err)
	}
	want := []string{"lock in run", "work in run", "save in run"}
	if store.runs != 1 || len(store.operations) != len(want) {
		t.Fatalf("runs = %d, operations = %v", store.runs, store.operations)
	}
	for index, operation := range want {
		if store.operations[index] != operation {
			t.Fatalf("operations = %v, want %v", store.operations, want)
		}
	}
}

func TestService_Execute_ExpiredRecord(t *testing.T) {
	store := newRecordStore()
	store.records["t1:POST /v1/watches:key_1-A"] = Record{Fingerprint: "old", CompletedAt: now.Add(-recordLifetime - time.Second)}
	calls := 0
	outcome, err := newService(store).Execute(context.Background(), validInput("f1"), countingWork(&calls, nil))
	if err != nil || outcome.IsReplay || calls != 1 {
		t.Fatalf("outcome = %+v, error = %v, calls = %d", outcome, err, calls)
	}
}

func TestService_Execute_StoreFailures(t *testing.T) {
	calls := 0
	for _, store := range []*recordStore{{records: map[string]Record{}, lockError: errStore}, {records: map[string]Record{}, saveError: errStore}} {
		if _, err := newService(store).Execute(context.Background(), validInput("f1"), countingWork(&calls, nil)); !errors.Is(err, errStore) || len(store.records) != 0 {
			t.Fatalf("error = %v, records = %d", err, len(store.records))
		}
	}
}

func TestService_PurgeExpired_Loops(t *testing.T) {
	store := newRecordStore()
	store.deleteBatches = []int{1000, 1000, 3}
	total, err := newService(store).PurgeExpired(context.Background())
	if err != nil || total != 2003 || len(store.cutoffs) != 3 || !store.cutoffs[0].Equal(now.Add(-24*time.Hour)) {
		t.Fatalf("total = %d, error = %v, cutoffs = %v", total, err, store.cutoffs)
	}
}

func TestService_PurgeExpired_Failure(t *testing.T) {
	store := newRecordStore()
	store.deleteError = errStore
	if _, err := newService(store).PurgeExpired(context.Background()); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	store := newRecordStore()
	service := newService(store)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	if _, err := service.Execute(ctx, validInput("f1"), countingWork(&calls, nil)); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want %v", err, context.Canceled)
	}
	if _, err := service.PurgeExpired(ctx); !errors.Is(err, context.Canceled) || store.runs != 0 || len(store.cutoffs) != 0 {
		t.Fatalf("error = %v, want %v", err, context.Canceled)
	}
}
