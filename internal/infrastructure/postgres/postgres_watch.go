package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
)

const (
	watchColumns          = "id, tenant_id, name, query_text, sources, languages, is_enabled, created_at, updated_at"
	saveWatchStatement    = "INSERT INTO catalog.watch (" + watchColumns + ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, query_text = EXCLUDED.query_text, sources = EXCLUDED.sources, languages = EXCLUDED.languages, is_enabled = EXCLUDED.is_enabled, updated_at = EXCLUDED.updated_at"
	findWatchStatement    = "SELECT " + watchColumns + " FROM catalog.watch WHERE tenant_id = $1 AND id = $2"
	listWatchesStatement  = "SELECT " + watchColumns + " FROM catalog.watch WHERE tenant_id = $1 AND ($2::timestamptz IS NULL OR (created_at, id) < ($2, $3::uuid)) ORDER BY created_at DESC, id DESC LIMIT $4"
	countWatchesStatement = "SELECT count(*) FROM catalog.watch WHERE tenant_id = $1"
	deleteWatchStatement  = "DELETE FROM catalog.watch WHERE tenant_id = $1 AND id = $2"
)

type WatchRepository struct {
	database *Database
}

func NewWatchRepository(database *Database) WatchRepository {
	return WatchRepository{database: database}
}

func (r WatchRepository) SaveWatch(ctx context.Context, saved watch.Watch) error {
	_, err := selectQuerier(ctx, r.database).Exec(ctx, saveWatchStatement,
		saved.ID(), saved.TenantID(), saved.Name(), saved.Query().Text(), toTextArray(saved.Sources()),
		toTextArray(saved.Languages()), saved.IsEnabled(), saved.CreatedAt(), saved.UpdatedAt())
	return mapConstraintError("saving watch", err, uniqueViolation, watch.ErrDuplicateName)
}

func (r WatchRepository) FindWatch(ctx context.Context, tenantID, id string) (watch.Watch, bool, error) {
	return findTenantRow(ctx, r.database, tenantID, rowQuery{statement: findWatchStatement, arguments: []any{tenantID, id}}, scanWatch)
}

func (r WatchRepository) ListWatches(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]watch.Watch, page.Cursor, error) {
	query := pageQuery{statement: listWatchesStatement, tenantID: tenantID, cursor: cursor, limit: limit}
	return listPage(ctx, r.database, query, scanWatch)
}

func (r WatchRepository) CountWatches(ctx context.Context, tenantID string) (int, error) {
	return countMatchingRows(ctx, r.database, rowQuery{statement: countWatchesStatement, arguments: []any{tenantID}})
}

func (r WatchRepository) DeleteWatch(ctx context.Context, tenantID, id string) error {
	query := rowQuery{statement: deleteWatchStatement, arguments: []any{tenantID, id}}
	return deleteRow(ctx, r.database, query, catalog.ErrWatchNotFound)
}

func scanWatch(row pgx.CollectableRow) (watch.Watch, page.Cursor, error) {
	var snapshot watch.WatchSnapshot
	if err := row.Scan(&snapshot.ID, &snapshot.TenantID, &snapshot.Name, &snapshot.QueryText, &snapshot.Sources,
		&snapshot.Languages, &snapshot.IsEnabled, &snapshot.CreatedAt, &snapshot.UpdatedAt); err != nil {
		return watch.Watch{}, page.Cursor{}, err
	}
	snapshot.CreatedAt, snapshot.UpdatedAt = snapshot.CreatedAt.UTC(), snapshot.UpdatedAt.UTC()
	restored, err := watch.RestoreWatch(snapshot)
	cursor, cursorErr := page.NewCursor(snapshot.CreatedAt, snapshot.ID)
	return restored, cursor, errors.Join(err, cursorErr)
}
