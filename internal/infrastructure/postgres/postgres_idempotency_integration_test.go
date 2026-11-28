//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
)

func lockFixtureRecord(database *Database, tenantID, scope string) (idempotency.Record, bool, error) {
	var record idempotency.Record
	var isFound bool
	err := runInTenant(database, tenantID, func(ctx context.Context) error {
		var err error
		record, isFound, err = NewIdempotencyRepository(database).LockRecord(ctx, scope)
		return err
	})
	return record, isFound, err
}

func TestIdempotencyRepository_SaveSnapshot_RoundTrip(t *testing.T) {
	_, database := prepareCatalog(t)
	repository := NewIdempotencyRepository(database)
	saved := idempotency.Record{Scope: "scope-1", Fingerprint: "print", Snapshot: []byte("abc"), CompletedAt: fixtureTime}
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		_, isFound, err := repository.LockRecord(ctx, saved.Scope)
		if err != nil || isFound {
			return errors.Join(err, errors.New("new record reported as found"))
		}
		return repository.SaveRecord(ctx, saved)
	})
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}
	found, isFound, err := lockFixtureRecord(database, tenantA, saved.Scope)
	if err != nil || !isFound {
		t.Fatalf("found = %t, error = %v", isFound, err)
	}
	assertEqual(t, found, saved)
}

func TestIdempotencyRepository_LockRecord_Waits(t *testing.T) {
	migrated, database := prepareCatalog(t)
	repository := NewIdempotencyRepository(database)
	completed := idempotency.Record{Scope: "scope-1", Fingerprint: "print", Snapshot: []byte("abc"), CompletedAt: fixtureTime}
	waiting := make(chan idempotency.Record, 1)
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		if _, _, err := repository.LockRecord(ctx, completed.Scope); err != nil {
			return err
		}
		go func() {
			record, _, _ := lockFixtureRecord(database, tenantA, completed.Scope)
			waiting <- record
		}()
		waitForBlockedQuery(t, migrated)
		return repository.SaveRecord(ctx, completed)
	})
	if err != nil {
		t.Fatalf("first transaction: %v", err)
	}
	assertEqual(t, <-waiting, completed)
}

func waitForBlockedQuery(t *testing.T, database testDatabase) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		if countRows(t, database, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") > 0 {
			return
		}
	}
	t.Fatal("no query blocked on a lock")
}

func TestIdempotencyRepository_LockRecord_Timeout(t *testing.T) {
	_, database := prepareCatalog(t)
	if _, _, err := lockFixtureRecord(database, tenantA, "scope-1"); err != nil {
		t.Fatalf("create: %v", err)
	}
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		if _, _, err := NewIdempotencyRepository(database).LockRecord(ctx, "scope-1"); err != nil {
			return err
		}
		shortContext, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		return NewTransactionRunner(database).Run(shortContext, tenantA, func(ctx context.Context) error {
			_, _, err := NewIdempotencyRepository(database).LockRecord(ctx, "scope-1")
			return err
		})
	})
	if err == nil {
		t.Fatal("lock behind a held lock did not time out")
	}
}

func TestIdempotencyRepository_LockRecord_Failures(t *testing.T) {
	_, database := prepareCatalog(t)
	repository := NewIdempotencyRepository(database)
	if _, _, err := repository.LockRecord(context.Background(), "scope-1"); !errors.Is(err, ErrNoTenantScope) {
		t.Fatalf("lock outside a transaction: error = %v", err)
	}
	if err := repository.SaveRecord(context.Background(), idempotency.Record{}); !errors.Is(err, ErrNoTenantScope) {
		t.Fatalf("save outside a transaction: error = %v", err)
	}
	if _, _, err := lockFixtureRecord(database, buildFixtureID(404), "scope-1"); err == nil {
		t.Fatal("lock for an unknown tenant succeeded")
	}
}

func TestIdempotencyRepository_DeleteExpired(t *testing.T) {
	migrated, database := prepareCatalog(t)
	migrated.seed(t, "INSERT INTO catalog.idempotency_record (tenant_id, scope, fingerprint, created_at) SELECT '"+tenantA+"', 'old-' || n, '', timestamptz '2025-12-01' FROM generate_series(1, 3) n",
		"INSERT INTO catalog.idempotency_record (tenant_id, scope, fingerprint, created_at) SELECT '"+tenantB+"', 'new-' || n, '', timestamptz '2026-02-01' FROM generate_series(1, 2) n")
	deleted, err := NewIdempotencyRepository(database).DeleteExpired(context.Background(), fixtureTime, 10)
	if err != nil || deleted != 3 {
		t.Fatalf("deleted = %d, error = %v", deleted, err)
	}
}
