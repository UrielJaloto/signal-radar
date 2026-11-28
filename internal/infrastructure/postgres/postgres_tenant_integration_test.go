//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

func createFixtureTenant(t *testing.T, database *Database, tenantID, userID string) error {
	t.Helper()
	created, err := tenant.NewTenant(tenantID, "Acme", fixtureTime)
	if err != nil {
		t.Fatalf("tenant: %v", err)
	}
	owner, err := tenant.NewOwner(tenantID, userID, userID+"@example.com")
	if err != nil {
		t.Fatalf("owner: %v", err)
	}
	entry, err := audit.NewEntry(audit.EntryInput{
		ID: buildFixtureID(900), TenantID: tenantID, ActorID: userID, Action: audit.ActionTenantCreated,
		ResourceID: tenantID, RequestID: "request-1", OccurredAt: fixtureTime,
	})
	if err != nil {
		t.Fatalf("entry: %v", err)
	}
	return NewTenantRepository(database).CreateTenant(context.Background(), created, owner, entry)
}

func TestTenantRepository_CreateTenant_RoundTrip(t *testing.T) {
	migrated := migrateTestDatabase(t)
	database := migrated.connect(t, "radar_api")
	if err := createFixtureTenant(t, database, tenantA, "user-1"); err != nil {
		t.Fatalf("save: %v", err)
	}
	owner, isFound, err := NewMemberRepository(database).FindMemberByUser(context.Background(), "user-1")
	if err != nil || !isFound || owner.TenantID() != tenantA || owner.Role() != tenant.RoleOwner {
		t.Fatalf("owner = %+v, error = %v", owner, err)
	}
	if entries := listFixtureEntries(t, database, tenantA); len(entries) != 1 || entries[0].Action() != audit.ActionTenantCreated {
		t.Fatalf("entries = %+v", entries)
	}
}

func TestTenantRepository_CreateTenant_Duplicate(t *testing.T) {
	migrated := migrateTestDatabase(t)
	database := migrated.connect(t, "radar_api")
	if err := createFixtureTenant(t, database, tenantA, "user-1"); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := createFixtureTenant(t, database, tenantB, "user-1"); !errors.Is(err, tenant.ErrDuplicateMember) {
		t.Fatalf("error = %v, want %v", err, tenant.ErrDuplicateMember)
	}
}
