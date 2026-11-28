//go:build integration

package postgres

import (
	"context"
	"net/netip"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

func mustParseAddress(t *testing.T, text string) netip.Addr {
	t.Helper()
	address, err := netip.ParseAddr(text)
	if err != nil {
		t.Fatalf("address: %v", err)
	}
	return address
}

func listFixtureEntries(t *testing.T, database *Database, tenantID string) []audit.Entry {
	t.Helper()
	var listed []audit.Entry
	err := runInTenant(database, tenantID, func(ctx context.Context) error {
		var err error
		listed, _, err = NewAuditRepository(database).ListEntries(ctx, tenantID, page.Cursor{}, page.DefaultLimit)
		return err
	})
	if err != nil {
		t.Fatalf("list entries: %v", err)
	}
	return listed
}

func TestAuditRepository_RecordEntry_RoundTrip(t *testing.T) {
	_, database := prepareCatalog(t)
	first, second := buildFixtureEntry(t, tenantA, 1, "203.0.113.7"), buildFixtureEntry(t, tenantA, 2, "")
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		repository := NewAuditRepository(database)
		if err := repository.RecordEntry(ctx, first); err != nil {
			return err
		}
		return repository.RecordEntry(ctx, second)
	})
	if err != nil {
		t.Fatalf("record: %v", err)
	}
	assertEqual(t, listFixtureEntries(t, database, tenantA), []audit.Entry{second, first})
}

func TestAuditRepository_TenantIsolation(t *testing.T) {
	_, database := prepareCatalog(t)
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		return NewAuditRepository(database).RecordEntry(ctx, buildFixtureEntry(t, tenantA, 1, ""))
	})
	if listed := listFixtureEntries(t, database, tenantB); err != nil || len(listed) != 0 {
		t.Fatalf("error = %v, tenant B listed %d entries", err, len(listed))
	}
}
