package postgres

import (
	"context"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
)

const (
	insertRecordStatement = "INSERT INTO catalog.idempotency_record (tenant_id, scope, fingerprint, created_at) VALUES ($1, $2, '', now()) ON CONFLICT DO NOTHING"
	lockRecordStatement   = "SELECT fingerprint, snapshot, completed_at FROM catalog.idempotency_record WHERE tenant_id = $1 AND scope = $2 FOR UPDATE"
	saveRecordStatement   = "UPDATE catalog.idempotency_record SET fingerprint = $3, snapshot = $4, completed_at = $5 WHERE tenant_id = $1 AND scope = $2"
	purgeRecordsStatement = "SELECT catalog.purge_idempotency_records($1, $2)"
)

type IdempotencyRepository struct {
	database *Database
}

func NewIdempotencyRepository(database *Database) IdempotencyRepository {
	return IdempotencyRepository{database: database}
}

func (r IdempotencyRepository) LockRecord(ctx context.Context, recordScope string) (idempotency.Record, bool, error) {
	scope, isScoped := readScope(ctx)
	if !isScoped {
		return idempotency.Record{}, false, ErrNoTenantScope
	}
	if _, err := scope.transaction.Exec(ctx, insertRecordStatement, scope.tenantID, recordScope); err != nil {
		return idempotency.Record{}, false, wrapError("inserting idempotency record", err)
	}
	record := idempotency.Record{Scope: recordScope}
	var completedAt *time.Time
	err := scope.transaction.QueryRow(ctx, lockRecordStatement, scope.tenantID, recordScope).
		Scan(&record.Fingerprint, &record.Snapshot, &completedAt)
	if err != nil {
		return idempotency.Record{}, false, wrapError("locking idempotency record", err)
	}
	record.CompletedAt = readNullableTime(completedAt)
	return record, completedAt != nil, nil
}

func (r IdempotencyRepository) SaveRecord(ctx context.Context, record idempotency.Record) error {
	scope, isScoped := readScope(ctx)
	if !isScoped {
		return ErrNoTenantScope
	}
	_, err := scope.transaction.Exec(ctx, saveRecordStatement, scope.tenantID, record.Scope,
		record.Fingerprint, record.Snapshot, record.CompletedAt)
	return wrapError("saving idempotency record", err)
}

func (r IdempotencyRepository) DeleteExpired(ctx context.Context, before time.Time, limit int) (int, error) {
	return countMatchingRows(ctx, r.database, rowQuery{statement: purgeRecordsStatement, arguments: []any{before, limit}})
}
