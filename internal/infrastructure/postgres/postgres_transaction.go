package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

const (
	setTenantStatement  = "SELECT set_config('radar.tenant_id', $1, true)"
	lockTenantStatement = "SELECT 1 FROM catalog.tenant WHERE id = $1 FOR UPDATE"
)

var (
	ErrTenantMismatch = errors.New("nested transaction for another tenant")
	ErrNoTenantScope  = errors.New("no tenant transaction in context")
)

type scopeKey struct{}

type tenantScope struct {
	transaction pgx.Tx
	tenantID    string
}

type TransactionRunner struct {
	database *Database
}

func NewTransactionRunner(database *Database) TransactionRunner {
	return TransactionRunner{database: database}
}

func (r TransactionRunner) Run(ctx context.Context, tenantID string, work func(context.Context) error) error {
	if scope, isScoped := readScope(ctx); isScoped {
		if scope.tenantID != tenantID {
			return ErrTenantMismatch
		}
		savepoint, err := scope.transaction.Begin(ctx)
		if err != nil {
			return wrapError("creating savepoint", err)
		}
		return completeTransaction(ctx, tenantScope{transaction: savepoint, tenantID: tenantID}, work)
	}
	transaction, err := r.database.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return wrapError("beginning transaction", err)
	}
	return completeTransaction(ctx, tenantScope{transaction: transaction, tenantID: tenantID}, work)
}

func (r TransactionRunner) LockTenant(ctx context.Context) error {
	scope, isScoped := readScope(ctx)
	if !isScoped {
		return ErrNoTenantScope
	}
	_, err := scope.transaction.Exec(ctx, lockTenantStatement, scope.tenantID)
	return wrapError("locking tenant", err)
}

func completeTransaction(ctx context.Context, scope tenantScope, work func(context.Context) error) error {
	defer rollbackOnPanic(ctx, scope.transaction)
	if _, err := scope.transaction.Exec(ctx, setTenantStatement, scope.tenantID); err != nil {
		return errors.Join(wrapError("setting tenant", err), rollback(ctx, scope.transaction))
	}
	if err := work(context.WithValue(ctx, scopeKey{}, scope)); err != nil {
		return errors.Join(err, rollback(ctx, scope.transaction))
	}
	return wrapError("committing transaction", scope.transaction.Commit(ctx))
}

func rollbackOnPanic(ctx context.Context, transaction pgx.Tx) {
	if recovered := recover(); recovered != nil {
		_ = transaction.Rollback(context.WithoutCancel(ctx))
		panic(recovered)
	}
}

func rollback(ctx context.Context, transaction pgx.Tx) error {
	return wrapError("rolling back transaction", transaction.Rollback(context.WithoutCancel(ctx)))
}

func readScope(ctx context.Context) (tenantScope, bool) {
	scope, isScoped := ctx.Value(scopeKey{}).(tenantScope)
	return scope, isScoped
}
