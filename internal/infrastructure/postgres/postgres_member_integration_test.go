//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
)

func buildFixtureInvitation(t *testing.T, tenantID, email string) tenant.Member {
	t.Helper()
	invitation, err := tenant.NewInvitation(tenantID, email, tenant.RoleEditor)
	if err != nil {
		t.Fatalf("invitation: %v", err)
	}
	return invitation
}

func saveFixtureMember(database *Database, member tenant.Member) error {
	return runInTenant(database, member.TenantID(), func(ctx context.Context) error {
		return NewMemberRepository(database).SaveMember(ctx, member)
	})
}

func TestMemberRepository_SaveMember_RoundTrip(t *testing.T) {
	_, database := prepareCatalog(t)
	repository := NewMemberRepository(database)
	member := buildFixtureInvitation(t, tenantA, "Ana@Example.com")
	if err := saveFixtureMember(database, member); err != nil {
		t.Fatalf("save invitation: %v", err)
	}
	invited, isFound, err := repository.FindInvitationByEmail(context.Background(), "ana@example.com")
	if err != nil || !isFound {
		t.Fatalf("find invitation: found = %t, error = %v", isFound, err)
	}
	assertEqual(t, invited, member)
	if err := member.JoinTenant("user-ana"); err != nil {
		t.Fatalf("join: %v", err)
	}
	if err := saveFixtureMember(database, member); err != nil {
		t.Fatalf("save member: %v", err)
	}
	joined, isFound, err := repository.FindMemberByUser(context.Background(), "user-ana")
	if err != nil || !isFound {
		t.Fatalf("find member: found = %t, error = %v", isFound, err)
	}
	assertEqual(t, joined, member)
}

func TestMemberRepository_ListAndCount(t *testing.T) {
	_, database := prepareCatalog(t)
	owner, err := tenant.NewOwner(tenantA, "user-owner", "owner@example.com")
	if err != nil {
		t.Fatalf("owner: %v", err)
	}
	for _, member := range []tenant.Member{owner, buildFixtureInvitation(t, tenantA, "editor@example.com")} {
		if err := saveFixtureMember(database, member); err != nil {
			t.Fatalf("save: %v", err)
		}
	}
	err = runInTenant(database, tenantA, func(ctx context.Context) error {
		repository := NewMemberRepository(database)
		owners, countError := repository.CountOwners(ctx, tenantA)
		listed, next, listError := repository.ListMembers(ctx, tenantA, page.Cursor{}, 1)
		rest, last, restError := repository.ListMembers(ctx, tenantA, next, 1)
		if owners != 1 || len(listed)+len(rest) != 2 || listed[0].Email() == rest[0].Email() || !last.IsZero() {
			t.Fatalf("owners = %d, pages = %v %v", owners, listed, rest)
		}
		return errors.Join(countError, listError, restError)
	})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
}

func TestMemberRepository_DeleteMember_Cases(t *testing.T) {
	_, database := prepareCatalog(t)
	if err := saveFixtureMember(database, buildFixtureInvitation(t, tenantA, "ana@example.com")); err != nil {
		t.Fatalf("save: %v", err)
	}
	repository := NewMemberRepository(database)
	deleteMember := func(ctx context.Context) error { return repository.DeleteMember(ctx, tenantA, "ANA@example.com") }
	if err := runInTenant(database, tenantA, deleteMember); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := runInTenant(database, tenantA, deleteMember); !errors.Is(err, membership.ErrMemberNotFound) {
		t.Fatalf("error = %v, want %v", err, membership.ErrMemberNotFound)
	}
}

func TestMemberRepository_TenantIsolation(t *testing.T) {
	_, database := prepareCatalog(t)
	if err := saveFixtureMember(database, buildFixtureInvitation(t, tenantA, "ana@example.com")); err != nil {
		t.Fatalf("save: %v", err)
	}
	err := runInTenant(database, tenantB, func(ctx context.Context) error {
		repository := NewMemberRepository(database)
		_, isFound, findError := repository.FindMemberByEmail(ctx, tenantB, "ana@example.com")
		listed, _, listError := repository.ListMembers(ctx, tenantB, page.Cursor{}, page.DefaultLimit)
		if isFound || len(listed) != 0 {
			t.Fatalf("tenant B found = %t, listed = %d", isFound, len(listed))
		}
		return errors.Join(findError, listError)
	})
	if err != nil {
		t.Fatalf("isolation: %v", err)
	}
}

func TestMemberRepository_OneTenantPerUser(t *testing.T) {
	_, database := prepareCatalog(t)
	for index, tenantID := range []string{tenantA, tenantB} {
		owner, err := tenant.NewOwner(tenantID, "user-1", "ana@example.com")
		if err != nil {
			t.Fatalf("owner: %v", err)
		}
		err = saveFixtureMember(database, owner)
		if index == 1 && !errors.Is(err, tenant.ErrDuplicateMember) {
			t.Fatalf("error = %v, want %v", err, tenant.ErrDuplicateMember)
		}
	}
}

func TestMemberRepository_FindInvitationByEmail_Oldest(t *testing.T) {
	_, database := prepareCatalog(t)
	for _, tenantID := range []string{tenantA, tenantB} {
		if err := saveFixtureMember(database, buildFixtureInvitation(t, tenantID, "ana@example.com")); err != nil {
			t.Fatalf("save: %v", err)
		}
	}
	found, isFound, err := NewMemberRepository(database).FindInvitationByEmail(context.Background(), "ana@example.com")
	if err != nil || !isFound || found.TenantID() != tenantA {
		t.Fatalf("found = %+v, error = %v", found, err)
	}
}
