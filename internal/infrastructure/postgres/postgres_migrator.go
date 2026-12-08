package postgres

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"slices"

	"github.com/jackc/pgx/v5"
)

const (
	unlockMigrationsStatement  = "SELECT pg_advisory_unlock(hashtext('radar-provision'))"
	prepareMigrationsStatement = "SELECT pg_advisory_lock(hashtext('radar-provision')); CREATE SCHEMA IF NOT EXISTS migration; CREATE TABLE IF NOT EXISTS migration.applied (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
	listAppliedStatement       = "SELECT version FROM migration.applied"
	recordAppliedStatement     = "INSERT INTO migration.applied (version) VALUES ($1)"
	migrationsFolder           = "migrations"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type Migrator struct {
	database *Database
	files    fs.FS
}

func NewMigrator(database *Database) (Migrator, error) {
	files, err := fs.Sub(migrationFiles, migrationsFolder)
	return Migrator{database: database, files: files}, wrapError("opening migrations", err)
}

func (m Migrator) Migrate(ctx context.Context) ([]string, error) {
	connection, err := m.database.pool.Acquire(ctx)
	if err != nil {
		return nil, wrapError("acquiring migration connection", err)
	}
	defer connection.Release()
	defer connection.Exec(context.WithoutCancel(ctx), unlockMigrationsStatement)
	if _, err := connection.Exec(ctx, prepareMigrationsStatement); err != nil {
		return nil, wrapError("preparing migrations", err)
	}
	pending, err := m.listPendingFiles(ctx, connection.Conn())
	if err != nil {
		return nil, err
	}
	for _, name := range pending {
		if err := m.applyFile(ctx, connection.Conn(), name); err != nil {
			return nil, err
		}
	}
	return pending, nil
}

func (m Migrator) listPendingFiles(ctx context.Context, connection *pgx.Conn) ([]string, error) {
	rows, _ := connection.Query(ctx, listAppliedStatement)
	applied, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, wrapError("listing applied migrations", err)
	}
	names, err := fs.Glob(m.files, "*.sql")
	slices.Sort(names)
	return slices.DeleteFunc(names, func(name string) bool { return slices.Contains(applied, name) }), wrapError("listing migration files", err)
}

func (m Migrator) applyFile(ctx context.Context, connection *pgx.Conn, name string) error {
	content, err := fs.ReadFile(m.files, name)
	if err != nil {
		return fmt.Errorf("reading migration %s: %w", name, err)
	}
	return wrapError("applying migration "+name, pgx.BeginFunc(ctx, connection, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, string(content)); err != nil {
			return err
		}
		_, err := transaction.Exec(ctx, recordAppliedStatement, name)
		return err
	}))
}
