//go:build integration

package postgres

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
)

func buildFixtureWatch(t *testing.T, tenantID string, number int, name string) watch.Watch {
	t.Helper()
	created, err := watch.NewWatch(watch.WatchInput{
		ID: buildFixtureID(number), TenantID: tenantID, Name: name, QueryText: `go "rate limit"`,
		Sources: []string{"github", "bluesky"}, Languages: []string{"pt", "en"}, IsEnabled: true,
		CreatedAt: fixtureTime.Add(time.Duration(number) * time.Second),
	})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	return created
}

func saveFixtureWatches(t *testing.T, database *Database, watches ...watch.Watch) {
	t.Helper()
	repository := NewWatchRepository(database)
	for _, saved := range watches {
		if err := runInTenant(database, saved.TenantID(), func(ctx context.Context) error { return repository.SaveWatch(ctx, saved) }); err != nil {
			t.Fatalf("save watch: %v", err)
		}
	}
}

func findFixtureWatch(t *testing.T, database *Database, tenantID, id string) (watch.Watch, bool) {
	t.Helper()
	var found watch.Watch
	var isFound bool
	err := runInTenant(database, tenantID, func(ctx context.Context) error {
		var err error
		found, isFound, err = NewWatchRepository(database).FindWatch(ctx, tenantID, id)
		return err
	})
	if err != nil {
		t.Fatalf("find watch: %v", err)
	}
	return found, isFound
}

func TestWatchRepository_SaveWatch_RoundTrip(t *testing.T) {
	_, database := prepareCatalog(t)
	saved := buildFixtureWatch(t, tenantA, 1, "Go jobs")
	saveFixtureWatches(t, database, saved)
	found, isFound := findFixtureWatch(t, database, tenantA, saved.ID())
	if !isFound {
		t.Fatal("saved watch not found")
	}
	assertEqual(t, found, saved)
	if err := saved.Rename("Golang jobs", fixtureTime.Add(time.Hour)); err != nil {
		t.Fatalf("rename: %v", err)
	}
	saved.Disable(fixtureTime.Add(time.Hour))
	saveFixtureWatches(t, database, saved)
	found, _ = findFixtureWatch(t, database, tenantA, saved.ID())
	assertEqual(t, found, saved)
}

func TestWatchRepository_FindWatch_OutsideTransaction(t *testing.T) {
	_, database := prepareCatalog(t)
	saved := buildFixtureWatch(t, tenantA, 1, "Go jobs")
	saveFixtureWatches(t, database, saved)
	repository := NewWatchRepository(database)
	found, isFound, err := repository.FindWatch(context.Background(), tenantA, saved.ID())
	if err != nil || !isFound {
		t.Fatalf("find without transaction: found = %t, err = %v", isFound, err)
	}
	assertEqual(t, found, saved)
	if _, isFound, err := repository.FindWatch(context.Background(), tenantB, saved.ID()); err != nil || isFound {
		t.Fatalf("other tenant: found = %t, err = %v", isFound, err)
	}
}

func TestWatchRepository_DuplicateName(t *testing.T) {
	_, database := prepareCatalog(t)
	saveFixtureWatches(t, database, buildFixtureWatch(t, tenantA, 1, "Go Jobs"))
	duplicate := buildFixtureWatch(t, tenantA, 2, "go jobs")
	err := runInTenant(database, tenantA, func(ctx context.Context) error { return NewWatchRepository(database).SaveWatch(ctx, duplicate) })
	if !errors.Is(err, watch.ErrDuplicateName) {
		t.Fatalf("error = %v, want %v", err, watch.ErrDuplicateName)
	}
}

func TestWatchRepository_TenantIsolation(t *testing.T) {
	_, database := prepareCatalog(t)
	repository := NewWatchRepository(database)
	saved := buildFixtureWatch(t, tenantA, 1, "Go jobs")
	saveFixtureWatches(t, database, saved)
	if _, isFound := findFixtureWatch(t, database, tenantB, saved.ID()); isFound {
		t.Fatal("tenant B found tenant A's watch")
	}
	err := runInTenant(database, tenantB, func(ctx context.Context) error {
		listed, _, err := repository.ListWatches(ctx, tenantB, page.Cursor{}, page.DefaultLimit)
		if len(listed) != 0 {
			t.Fatalf("tenant B listed %d watches", len(listed))
		}
		return errors.Join(err, repository.DeleteWatch(ctx, tenantB, saved.ID()))
	})
	if !errors.Is(err, catalog.ErrWatchNotFound) {
		t.Fatalf("error = %v, want %v", err, catalog.ErrWatchNotFound)
	}
}

func TestWatchRepository_DeleteWatch_Removes(t *testing.T) {
	_, database := prepareCatalog(t)
	saved := buildFixtureWatch(t, tenantA, 1, "Go jobs")
	saveFixtureWatches(t, database, saved)
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		return NewWatchRepository(database).DeleteWatch(ctx, tenantA, saved.ID())
	})
	if _, isFound := findFixtureWatch(t, database, tenantA, saved.ID()); err != nil || isFound {
		t.Fatalf("error = %v, still found = %t", err, isFound)
	}
}

func TestWatchRepository_ListWatches_Pagination(t *testing.T) {
	_, database := prepareCatalog(t)
	for number := 1; number <= 30; number++ {
		saveFixtureWatches(t, database, buildFixtureWatch(t, tenantA, number, buildFixtureID(number)))
	}
	seen := map[string]bool{}
	cursor := page.Cursor{}
	for _, want := range []int{25, 5} {
		err := runInTenant(database, tenantA, func(ctx context.Context) error {
			listed, next, err := NewWatchRepository(database).ListWatches(ctx, tenantA, cursor, page.DefaultLimit)
			for _, item := range listed {
				seen[item.ID()] = true
			}
			if len(listed) != want {
				t.Fatalf("page size = %d, want %d", len(listed), want)
			}
			cursor = next
			return err
		})
		if err != nil {
			t.Fatalf("list: %v", err)
		}
	}
	if len(seen) != 30 || !cursor.IsZero() {
		t.Fatalf("distinct = %d, last cursor zero = %t", len(seen), cursor.IsZero())
	}
}

func TestWatchRepository_CountWatches_Serialized(t *testing.T) {
	migrated, database := prepareCatalog(t)
	for number := 1; number <= 49; number++ {
		saveFixtureWatches(t, database, buildFixtureWatch(t, tenantA, number, buildFixtureID(number)))
	}
	runner, repository := NewTransactionRunner(database), NewWatchRepository(database)
	var inserted atomic.Int32
	var group sync.WaitGroup
	for attempt := range 2 {
		candidate := buildFixtureWatch(t, tenantA, 100+attempt, buildFixtureID(100+attempt))
		group.Go(func() {
			err := runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
				isInserted, err := insertBelowLimit(ctx, runner, repository, candidate)
				if isInserted {
					inserted.Add(1)
				}
				return err
			})
			if err != nil {
				t.Errorf("run: %v", err)
			}
		})
	}
	group.Wait()
	if count := countRows(t, migrated, "SELECT count(*) FROM catalog.watch"); inserted.Load() != 1 || count != 50 {
		t.Fatalf("inserted = %d, watches = %d", inserted.Load(), count)
	}
}

func insertBelowLimit(ctx context.Context, runner TransactionRunner, repository WatchRepository, candidate watch.Watch) (bool, error) {
	if err := runner.LockTenant(ctx); err != nil {
		return false, err
	}
	count, err := repository.CountWatches(ctx, tenantA)
	if err != nil || count >= 50 {
		return false, err
	}
	return true, repository.SaveWatch(ctx, candidate)
}

func TestTransactionRunner_Run_SpansRepositories(t *testing.T) {
	migrated, database := prepareCatalog(t)
	errWork := errors.New("work failed")
	entry := buildFixtureEntry(t, tenantA, 1, "")
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		saveError := NewWatchRepository(database).SaveWatch(ctx, buildFixtureWatch(t, tenantA, 1, "Go jobs"))
		return errors.Join(saveError, NewAuditRepository(database).RecordEntry(ctx, entry), errWork)
	})
	if !errors.Is(err, errWork) {
		t.Fatalf("error = %v, want %v", err, errWork)
	}
	if watches, entries := countRows(t, migrated, "SELECT count(*) FROM catalog.watch"), countRows(t, migrated, "SELECT count(*) FROM catalog.audit_entry"); watches+entries != 0 {
		t.Fatalf("watches = %d, entries = %d", watches, entries)
	}
}

func buildFixtureEntry(t *testing.T, tenantID string, number int, clientAddress string) audit.Entry {
	t.Helper()
	input := audit.EntryInput{
		ID: buildFixtureID(number), TenantID: tenantID, ActorID: "user-1", Action: audit.ActionWatchCreated,
		ResourceID: "resource-1", RequestID: "request-1", OccurredAt: fixtureTime.Add(time.Duration(number) * time.Second),
	}
	if clientAddress != "" {
		input.ClientAddress = mustParseAddress(t, clientAddress)
	}
	entry, err := audit.NewEntry(input)
	if err != nil {
		t.Fatalf("entry: %v", err)
	}
	return entry
}
