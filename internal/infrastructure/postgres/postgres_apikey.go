package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

const (
	keyColumns          = "id, tenant_id, name, token_hash, scopes, created_at, last_used_at, revoked_at"
	saveKeyStatement    = "INSERT INTO catalog.api_key (" + keyColumns + ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
	findByHashStatement = "SELECT " + keyColumns + " FROM catalog.find_api_key_by_hash($1)"
	findKeyStatement    = "SELECT " + keyColumns + " FROM catalog.api_key WHERE tenant_id = $1 AND id = $2"
	listKeysStatement   = "SELECT " + keyColumns + " FROM catalog.api_key WHERE tenant_id = $1 AND ($2::timestamptz IS NULL OR (created_at, id) < ($2, $3::uuid)) ORDER BY created_at DESC, id DESC LIMIT $4"
	updateKeyStatement  = "UPDATE catalog.api_key SET last_used_at = $3, revoked_at = $4 WHERE tenant_id = $1 AND id = $2"
)

type APIKeyRepository struct {
	database *Database
}

func NewAPIKeyRepository(database *Database) APIKeyRepository {
	return APIKeyRepository{database: database}
}

func (r APIKeyRepository) SaveKey(ctx context.Context, key apikey.APIKey) error {
	_, err := selectQuerier(ctx, r.database).Exec(ctx, saveKeyStatement, key.ID(), key.TenantID(), key.Name(),
		key.Hash(), key.Scopes(), key.CreatedAt(), toNullableTime(key.LastUsedAt()), toNullableTime(key.RevokedAt()))
	return wrapError("saving api key", err)
}

func (r APIKeyRepository) FindKeyByHash(ctx context.Context, hash []byte) (apikey.APIKey, bool, error) {
	return findOne(ctx, r.database, rowQuery{statement: findByHashStatement, arguments: []any{hash}}, scanKey)
}

func (r APIKeyRepository) FindKey(ctx context.Context, tenantID, id string) (apikey.APIKey, bool, error) {
	return findOne(ctx, r.database, rowQuery{statement: findKeyStatement, arguments: []any{tenantID, id}}, scanKey)
}

func (r APIKeyRepository) ListKeys(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]apikey.APIKey, page.Cursor, error) {
	query := pageQuery{statement: listKeysStatement, tenantID: tenantID, cursor: cursor, limit: limit}
	return listPage(ctx, r.database, query, scanKey)
}

func (r APIKeyRepository) UpdateKey(ctx context.Context, key apikey.APIKey) error {
	tag, err := selectQuerier(ctx, r.database).Exec(ctx, updateKeyStatement, key.TenantID(), key.ID(),
		toNullableTime(key.LastUsedAt()), toNullableTime(key.RevokedAt()))
	if err != nil {
		return wrapError("updating api key", err)
	}
	if tag.RowsAffected() == 0 {
		return access.ErrKeyNotFound
	}
	return nil
}

func scanKey(row pgx.CollectableRow) (apikey.APIKey, page.Cursor, error) {
	var snapshot apikey.KeySnapshot
	var lastUsedAt, revokedAt *time.Time
	if err := row.Scan(&snapshot.ID, &snapshot.TenantID, &snapshot.Name, &snapshot.Hash, &snapshot.Scopes,
		&snapshot.CreatedAt, &lastUsedAt, &revokedAt); err != nil {
		return apikey.APIKey{}, page.Cursor{}, err
	}
	snapshot.CreatedAt = snapshot.CreatedAt.UTC()
	snapshot.LastUsedAt, snapshot.RevokedAt = readNullableTime(lastUsedAt), readNullableTime(revokedAt)
	key, err := apikey.RestoreAPIKey(snapshot)
	cursor, cursorErr := page.NewCursor(snapshot.CreatedAt, snapshot.ID)
	return key, cursor, errors.Join(err, cursorErr)
}
