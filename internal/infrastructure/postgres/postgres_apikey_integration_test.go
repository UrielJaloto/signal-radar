//go:build integration

package postgres

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

func buildFixtureKey(t *testing.T, tenantID string, number int) apikey.APIKey {
	t.Helper()
	key, err := apikey.NewAPIKey(apikey.KeyInput{
		ID: buildFixtureID(number), TenantID: tenantID, Name: "ci", Hash: bytes.Repeat([]byte{byte(number)}, 32),
		Scopes: []string{apikey.ScopeReadWatches, apikey.ScopeReadSignals}, CreatedAt: fixtureTime,
	})
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	return key
}

func saveFixtureKey(t *testing.T, database *Database, key apikey.APIKey) {
	t.Helper()
	if err := runInTenant(database, key.TenantID(), func(ctx context.Context) error { return NewAPIKeyRepository(database).SaveKey(ctx, key) }); err != nil {
		t.Fatalf("save key: %v", err)
	}
}

func TestAPIKeyRepository_SaveKey_RoundTrip(t *testing.T) {
	_, database := prepareCatalog(t)
	key := buildFixtureKey(t, tenantA, 1)
	saveFixtureKey(t, database, key)
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		repository := NewAPIKeyRepository(database)
		found, isFound, findError := repository.FindKey(ctx, tenantA, key.ID())
		listed, _, listError := repository.ListKeys(ctx, tenantA, page.Cursor{}, page.DefaultLimit)
		if !isFound || len(listed) != 1 {
			t.Fatalf("found = %t, listed = %d", isFound, len(listed))
		}
		assertEqual(t, found, key)
		assertEqual(t, listed[0], key)
		return errors.Join(findError, listError)
	})
	if err != nil {
		t.Fatalf("find: %v", err)
	}
}

func TestAPIKeyRepository_FindByHash_Revoked(t *testing.T) {
	_, database := prepareCatalog(t)
	key := buildFixtureKey(t, tenantA, 1)
	saveFixtureKey(t, database, key)
	revokedAt := fixtureTime.Add(time.Hour)
	if err := key.Revoke(revokedAt); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := runInTenant(database, tenantA, func(ctx context.Context) error { return NewAPIKeyRepository(database).UpdateKey(ctx, key) }); err != nil {
		t.Fatalf("update: %v", err)
	}
	found, isFound, err := NewAPIKeyRepository(database).FindKeyByHash(context.Background(), key.Hash())
	if err != nil || !isFound || !found.RevokedAt().Equal(revokedAt) {
		t.Fatalf("found = %+v, error = %v", found, err)
	}
}

func TestAPIKeyRepository_FindKeyByHash_NoTenantScope(t *testing.T) {
	_, database := prepareCatalog(t)
	key := buildFixtureKey(t, tenantA, 1)
	saveFixtureKey(t, database, key)
	found, isFound, err := NewAPIKeyRepository(database).FindKeyByHash(context.Background(), key.Hash())
	if err != nil || !isFound {
		t.Fatalf("found = %t, error = %v", isFound, err)
	}
	assertEqual(t, found, key)
}

func TestAPIKeyRepository_TenantIsolation(t *testing.T) {
	_, database := prepareCatalog(t)
	key := buildFixtureKey(t, tenantA, 1)
	saveFixtureKey(t, database, key)
	err := runInTenant(database, tenantB, func(ctx context.Context) error {
		repository := NewAPIKeyRepository(database)
		_, isFound, findError := repository.FindKey(ctx, tenantB, key.ID())
		listed, _, listError := repository.ListKeys(ctx, tenantB, page.Cursor{}, page.DefaultLimit)
		if isFound || len(listed) != 0 {
			t.Fatalf("tenant B found = %t, listed = %d", isFound, len(listed))
		}
		return errors.Join(findError, listError, repository.UpdateKey(ctx, buildFixtureKey(t, tenantB, 1)))
	})
	if !errors.Is(err, access.ErrKeyNotFound) {
		t.Fatalf("error = %v, want %v", err, access.ErrKeyNotFound)
	}
}
