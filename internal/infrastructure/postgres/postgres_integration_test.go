//go:build integration

package postgres

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
)

const (
	tenantA = "0193a1b2-0000-7000-8000-00000000000a"
	tenantB = "0193a1b2-0000-7000-8000-00000000000b"
)

var rolePasswordKeys = map[string]string{
	"postgres":        "RADAR_POSTGRES_OWNER_PASSWORD",
	"radar_api":       "RADAR_POSTGRES_RADAR_API_PASSWORD",
	"radar_index":     "RADAR_POSTGRES_RADAR_INDEX_PASSWORD",
	"radar_alert":     "RADAR_POSTGRES_RADAR_ALERT_PASSWORD",
	"radar_provision": "RADAR_POSTGRES_RADAR_PROVISION_PASSWORD",
}

type testDatabase struct {
	name string
}

func readComposeValue(t testing.TB, key string) string {
	t.Helper()
	if value, isSet := os.LookupEnv("RADAR_TEST_" + strings.TrimPrefix(key, "RADAR_")); isSet {
		return value
	}
	file, err := os.Open(filepath.Join("..", "..", "..", "env", ".env"))
	if err != nil {
		t.Fatalf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %v", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if name, value, isPair := strings.Cut(scanner.Text(), "="); isPair && name == key {
			return value
		}
	}
	t.Fatalf("%s missing from env/.env", key)
	return ""
}

func readTestHost() string {
	if host, isSet := os.LookupEnv("RADAR_TEST_POSTGRES_HOST"); isSet {
		return host
	}
	return "localhost:15432"
}

func connectRole(t testing.TB, databaseName, role string) *Database {
	t.Helper()
	tlsConfig := buildTestTLSConfig(t)
	database, err := NewDatabase(DatabaseSettings{
		URL:      "postgres://" + role + "@" + readTestHost() + "/" + databaseName + "?sslmode=verify-full",
		Password: readComposeValue(t, rolePasswordKeys[role]), TLS: tlsConfig,
		MaximumConnections: 8, StatementTimeout: 30 * time.Second, ConnectionLifetime: time.Hour,
	})
	if err != nil {
		t.Fatalf("database: %v", err)
	}
	if err := database.Open(context.Background()); err != nil {
		t.Fatalf("postgres is down, run docker compose -f env/compose.yaml up -d --wait postgres: %v", err)
	}
	t.Cleanup(func() { _ = database.Close(context.Background()) })
	return database
}

func createTestDatabase(t testing.TB) testDatabase {
	t.Helper()
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	name := "radar_test_" + hex.EncodeToString(suffix)
	administrator := connectRole(t, "radar", "postgres")
	if _, err := administrator.pool.Exec(context.Background(), "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()+" OWNER radar_provision"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = administrator.pool.Exec(context.Background(), "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	})
	return testDatabase{name: name}
}

func migrateTestDatabase(t testing.TB) testDatabase {
	t.Helper()
	created := createTestDatabase(t)
	if _, err := newMigrator(t, connectRole(t, created.name, "radar_provision")).Migrate(context.Background()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return created
}

func (d testDatabase) connect(t testing.TB, role string) *Database {
	t.Helper()
	return connectRole(t, d.name, role)
}

func (d testDatabase) seed(t testing.TB, statements ...string) {
	t.Helper()
	administrator := d.connect(t, "postgres")
	for _, statement := range statements {
		if _, err := administrator.pool.Exec(context.Background(), statement); err != nil {
			t.Fatalf("seed %q: %v", statement, err)
		}
	}
}

func seedTenants(t *testing.T, database testDatabase) {
	t.Helper()
	database.seed(t,
		"INSERT INTO catalog.tenant VALUES ('"+tenantA+"', 'a', now()), ('"+tenantB+"', 'b', now())",
	)
}

func insertWatch(ctx context.Context, database *Database, tenantID, id, name string) error {
	_, err := selectQuerier(ctx, database).Exec(ctx,
		"INSERT INTO catalog.watch VALUES ($1, $2, $3, 'go', '{}', '{}', true, now(), now())", id, tenantID, name)
	return err
}

func countRows(t *testing.T, database testDatabase, statement string) int {
	t.Helper()
	var count int
	if err := database.connect(t, "postgres").pool.QueryRow(context.Background(), statement).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	return count
}

func countMigrationFiles(t *testing.T) int {
	t.Helper()
	entries, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		t.Fatalf("migrations: %v", err)
	}
	return len(entries)
}

func TestMigrator_Migrate_Idempotent(t *testing.T) {
	created := createTestDatabase(t)
	migrator := newMigrator(t, created.connect(t, "radar_provision"))
	first, err := migrator.Migrate(context.Background())
	if err != nil || len(first) != countMigrationFiles(t) {
		t.Fatalf("first = %v, error = %v", first, err)
	}
	if second, err := migrator.Migrate(context.Background()); err != nil || len(second) != 0 {
		t.Fatalf("second = %v, error = %v", second, err)
	}
}

func TestMigrator_Migrate_Concurrent(t *testing.T) {
	created := createTestDatabase(t)
	migrator := newMigrator(t, created.connect(t, "radar_provision"))
	var applied atomic.Int32
	var appliers atomic.Int32
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			names, err := migrator.Migrate(context.Background())
			if err != nil {
				t.Errorf("migrate: %v", err)
			}
			applied.Add(int32(len(names)))
			if len(names) > 0 {
				appliers.Add(1)
			}
		})
	}
	group.Wait()
	if int(applied.Load()) != countMigrationFiles(t) || appliers.Load() != 1 {
		t.Fatalf("applied = %d by %d migrators", applied.Load(), appliers.Load())
	}
}

func TestMigrator_Migrate_Unavailable(t *testing.T) {
	created := createTestDatabase(t)
	database := created.connect(t, "radar_provision")
	_ = database.Close(context.Background())
	if _, err := newMigrator(t, database).Migrate(context.Background()); err == nil {
		t.Fatal("migrate on a closed pool succeeded")
	}
}

func TestTransactionRunner_Run_Cases(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	database := migrated.connect(t, "radar_api")
	runner := NewTransactionRunner(database)
	errWork := errors.New("work failed")
	err := runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
		return insertWatch(ctx, database, tenantA, "0193a1b2-0000-7000-8000-000000000001", "committed")
	})
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	err = runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
		_ = insertWatch(ctx, database, tenantA, "0193a1b2-0000-7000-8000-000000000002", "rolled back")
		return errWork
	})
	if !errors.Is(err, errWork) {
		t.Fatalf("error = %v, want %v", err, errWork)
	}
	func() {
		defer func() {
			if recovered := recover(); recovered != "boom" {
				t.Fatalf("recovered = %v, want boom", recovered)
			}
		}()
		_ = runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
			_ = insertWatch(ctx, database, tenantA, "0193a1b2-0000-7000-8000-000000000003", "panicked")
			panic("boom")
		})
	}()
	if count := countRows(t, migrated, "SELECT count(*) FROM catalog.watch"); count != 1 {
		t.Fatalf("watches = %d, want 1", count)
	}
}

func TestTransactionRunner_Run_InvalidTenant(t *testing.T) {
	migrated := migrateTestDatabase(t)
	database := migrated.connect(t, "radar_api")
	isCalled := false
	err := NewTransactionRunner(database).Run(context.Background(), "not-a-uuid", func(ctx context.Context) error {
		isCalled = true
		_, err := selectQuerier(ctx, database).Exec(ctx, "SELECT * FROM catalog.watch")
		return err
	})
	if err == nil || !isCalled {
		t.Fatalf("error = %v, called = %t", err, isCalled)
	}
}

func TestTransactionRunner_Run_Unavailable(t *testing.T) {
	database, err := NewDatabase(DatabaseSettings{
		URL: "postgres://radar_api@localhost:1/radar?sslmode=verify-full", TLS: buildTestTLSConfig(t),
		MaximumConnections: 1, StatementTimeout: time.Second, ConnectionLifetime: time.Hour,
	})
	if err != nil {
		t.Fatalf("database: %v", err)
	}
	var unavailable *resilience.UnavailableError
	if err := NewTransactionRunner(database).Run(context.Background(), tenantA, func(context.Context) error { return nil }); !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want unavailable", err)
	}
}

func buildTestTLSConfig(t testing.TB) *tls.Config {
	t.Helper()
	config, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: filepath.Join("..", "..", "..", "env", "secrets", "tls", "postgres", "ca.crt")})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	return config
}

func TestMigrator_Migrate_AuditEntryIsAppendOnly(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	migrated.seed(t, "INSERT INTO catalog.audit_entry VALUES ('0193a1b2-0000-7000-8000-0000000000e1', '"+tenantA+"', 'u1', 'watch.create', 'w1', 'r1', NULL, now())")
	_, err := migrated.connect(t, "postgres").pool.Exec(context.Background(), "UPDATE catalog.audit_entry SET action = 'watch.delete'")
	if readErrorCode(err) != "P0001" {
		t.Fatalf("error = %v, want P0001", err)
	}
}

func TestMigrator_Migrate_RowLevelSecurityHidesOtherTenants(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	migrated.seed(t,
		"INSERT INTO catalog.watch VALUES ('0193a1b2-0000-7000-8000-000000000011', '"+tenantA+"', 'a', 'go', '{}', '{}', true, now(), now())",
		"INSERT INTO catalog.watch VALUES ('0193a1b2-0000-7000-8000-000000000012', '"+tenantB+"', 'b', 'go', '{}', '{}', true, now(), now())",
	)
	database := migrated.connect(t, "radar_api")
	var names []string
	err := NewTransactionRunner(database).Run(context.Background(), tenantB, func(ctx context.Context) error {
		rows, err := selectQuerier(ctx, database).Query(ctx, "SELECT name FROM catalog.watch")
		if err != nil {
			return err
		}
		names, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil || len(names) != 1 || names[0] != "b" {
		t.Fatalf("names = %v, error = %v", names, err)
	}
}

func TestMigrator_Migrate_RowLevelSecurityNeedsTenant(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	rows, err := migrated.connect(t, "radar_api").pool.Query(context.Background(), "SELECT id FROM catalog.watch")
	if err == nil {
		rows.Close()
		err = rows.Err()
	}
	if err == nil {
		t.Fatal("query without a tenant succeeded")
	}
}

func TestTransactionRunner_Run_Nested(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	database := migrated.connect(t, "radar_api")
	runner := NewTransactionRunner(database)
	err := runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
		return runner.Run(ctx, tenantA, func(nested context.Context) error {
			return insertWatch(nested, database, tenantA, "0193a1b2-0000-7000-8000-000000000021", "nested")
		})
	})
	if err != nil || countRows(t, migrated, "SELECT count(*) FROM catalog.watch") != 1 {
		t.Fatalf("error = %v", err)
	}
	err = runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
		return runner.Run(ctx, tenantB, func(context.Context) error { return nil })
	})
	if !errors.Is(err, ErrTenantMismatch) {
		t.Fatalf("error = %v, want %v", err, ErrTenantMismatch)
	}
}

func TestTransactionRunner_Run_NestedFailureKeepsOuter(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	migrated.seed(t, "INSERT INTO catalog.watch VALUES ('0193a1b2-0000-7000-8000-000000000031', '"+tenantA+"', 'taken', 'go', '{}', '{}', true, now(), now())")
	database := migrated.connect(t, "radar_api")
	runner := NewTransactionRunner(database)
	err := runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
		nestedError := runner.Run(ctx, tenantA, func(nested context.Context) error {
			return insertWatch(nested, database, tenantA, "0193a1b2-0000-7000-8000-000000000032", "TAKEN")
		})
		if readErrorCode(nestedError) != uniqueViolation {
			t.Errorf("nested error = %v, want a unique violation", nestedError)
		}
		return insertWatch(ctx, database, tenantA, "0193a1b2-0000-7000-8000-000000000033", "outer")
	})
	if err != nil || countRows(t, migrated, "SELECT count(*) FROM catalog.watch WHERE name IN ('outer', 'TAKEN')") != 1 {
		t.Fatalf("error = %v", err)
	}
}

func TestMigrator_Migrate_DefinerFunctionsBypassOnlyThere(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	migrated.seed(t, "INSERT INTO catalog.member VALUES ('"+tenantA+"', 'ana@example.com', 'u1', 'owner', 'active', now())")
	api := migrated.connect(t, "radar_api")
	var email string
	if err := api.pool.QueryRow(context.Background(), "SELECT email FROM catalog.find_member_by_user('u1')").Scan(&email); err != nil || email != "ana@example.com" {
		t.Fatalf("email = %s, error = %v", email, err)
	}
	var purged int
	if err := migrated.connect(t, "radar_index").pool.QueryRow(context.Background(), "SELECT signals.purge_expired(now(), 10)").Scan(&purged); err != nil {
		t.Fatalf("purge error = %v", err)
	}
	rows, err := migrated.connect(t, "radar_alert").pool.Query(context.Background(), "SELECT * FROM alerting.list_recent_statuses('0193a1b2-0000-7000-8000-000000000041', 5)")
	if err != nil {
		t.Fatalf("statuses error = %v", err)
	}
	rows.Close()
	if _, err := api.pool.Exec(context.Background(), "SELECT * FROM catalog.member"); err == nil {
		t.Fatal("direct member read without a tenant succeeded")
	}
	_, err = migrated.connect(t, "radar_index").pool.Exec(context.Background(), "SELECT * FROM alerting.claim_due_deliveries(now(), 1, '1 minute')")
	if readErrorCode(err) != "42501" {
		t.Fatalf("error = %v, want 42501", err)
	}
}

func TestMigrator_Migrate_RolesHaveLeastPrivilege(t *testing.T) {
	migrated := migrateTestDatabase(t)
	statements := []struct {
		role      string
		statement string
	}{
		{role: "radar_index", statement: "SELECT * FROM catalog.watch"},
		{role: "radar_api", statement: "DROP TABLE catalog.watch"},
		{role: "radar_index", statement: "DELETE FROM signals.signal"},
	}
	for _, testCase := range statements {
		database := migrated.connect(t, testCase.role)
		err := NewTransactionRunner(database).Run(context.Background(), tenantA, func(ctx context.Context) error {
			_, err := selectQuerier(ctx, database).Exec(ctx, testCase.statement)
			return err
		})
		if readErrorCode(err) != "42501" {
			t.Fatalf("%s %q: error = %v, want 42501", testCase.role, testCase.statement, err)
		}
	}
}

func TestDatabase_Open_Unavailable(t *testing.T) {
	database, err := NewDatabase(DatabaseSettings{
		URL: "postgres://radar_api@localhost:1/radar?sslmode=verify-full", TLS: buildTestTLSConfig(t),
		MaximumConnections: 1, StatementTimeout: time.Second, ConnectionLifetime: time.Hour,
	})
	if err != nil {
		t.Fatalf("database: %v", err)
	}
	var unavailable *resilience.UnavailableError
	if err := database.Open(context.Background()); !errors.As(err, &unavailable) || unavailable.Dependency != "postgres" {
		t.Fatalf("error = %v, want unavailable postgres", err)
	}
}

func TestTransactionRunner_LockTenant_Cases(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	runner := NewTransactionRunner(migrated.connect(t, "radar_api"))
	locked, release := make(chan struct{}), make(chan struct{})
	var isFirstDone atomic.Bool
	var group sync.WaitGroup
	group.Go(func() {
		_ = runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
			if err := runner.LockTenant(ctx); err != nil {
				t.Errorf("first lock: %v", err)
			}
			close(locked)
			<-release
			isFirstDone.Store(true)
			return nil
		})
	})
	<-locked
	group.Go(func() {
		_ = runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
			if err := runner.LockTenant(ctx); err != nil || !isFirstDone.Load() {
				t.Errorf("second lock returned before the first commit: %v", err)
			}
			return nil
		})
	})
	close(release)
	group.Wait()
}

func TestMigrator_Migrate_SearchUsesFoldedText(t *testing.T) {
	migrated := migrateTestDatabase(t)
	migrated.seed(t, `INSERT INTO signals.signal (tenant_id, watch_ids, fingerprint, source, external_id, url, author_handle, language, text,
		folded_text, topics, sentiment, is_job_posting, summary, published_at, received_at, classified_at)
		VALUES ('`+tenantA+`', '{}', 'f1', 'feed', 'e1', 'https://example.com', 'ana', 'pt', 'Ação rápida', 'acao rapida', '{go}', 'neutral', false, 's', now(), now(), now())`)
	if count := countRows(t, migrated, "SELECT count(*) FROM signals.signal WHERE search @@ to_tsquery('simple', 'acao & rapida')"); count != 1 {
		t.Fatalf("matches = %d, want 1", count)
	}
}

func TestMigrator_Migrate_FileFailures(t *testing.T) {
	cases := map[string]fstest.MapFS{
		"unreadable":  {"0001_folder.sql/inner": {Data: []byte("SELECT 1")}},
		"invalid sql": {"0001_bad.sql": {Data: []byte("SELECT FROM nowhere")}},
		"lost ledger": {"0001_drop.sql": {Data: []byte("DROP TABLE migration.applied")}},
	}
	for name, files := range cases {
		t.Run(name, func(t *testing.T) {
			created := createTestDatabase(t)
			migrator := Migrator{database: created.connect(t, "radar_provision"), files: files}
			if _, err := migrator.Migrate(context.Background()); err == nil {
				t.Fatal("migrate succeeded")
			}
		})
	}
}

func TestMigrator_Migrate_LedgerFailures(t *testing.T) {
	created := createTestDatabase(t)
	if _, err := newMigrator(t, created.connect(t, "radar_api")).Migrate(context.Background()); err == nil {
		t.Fatal("migrate without create privilege succeeded")
	}
	created.seed(t, "CREATE SCHEMA migration AUTHORIZATION postgres", "CREATE TABLE migration.applied (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())", "GRANT USAGE, CREATE ON SCHEMA migration TO radar_provision")
	if _, err := newMigrator(t, created.connect(t, "radar_provision")).Migrate(context.Background()); err == nil {
		t.Fatal("migrate with an unreadable ledger succeeded")
	}
}

func TestTransactionRunner_Run_StatementFailures(t *testing.T) {
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	database := migrated.connect(t, "radar_api")
	runner := NewTransactionRunner(database)
	if err := runner.Run(context.Background(), "\x00", func(context.Context) error { return nil }); err == nil {
		t.Fatal("tenant with a null byte was accepted")
	}
	err := runner.Run(context.Background(), tenantA, func(ctx context.Context) error {
		_, _ = selectQuerier(ctx, database).Exec(ctx, "SELECT FROM nowhere")
		return runner.Run(ctx, tenantA, func(context.Context) error { return nil })
	})
	if err == nil {
		t.Fatal("savepoint on an aborted transaction succeeded")
	}
}

var fixtureTime = time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC)

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("no randomness") }

func buildFixtureID(number int) string {
	return fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", number)
}

func buildTestCipher(t *testing.T, purpose string, random io.Reader) secret.Cipher {
	t.Helper()
	cipher, err := secret.NewCipher(bytes.Repeat([]byte{7}, 32), purpose, random)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	return cipher
}

func runInTenant(database *Database, tenantID string, work func(context.Context) error) error {
	return NewTransactionRunner(database).Run(context.Background(), tenantID, work)
}

func prepareCatalog(t *testing.T) (testDatabase, *Database) {
	t.Helper()
	migrated := migrateTestDatabase(t)
	seedTenants(t, migrated)
	return migrated, migrated.connect(t, "radar_api")
}

func buildClosedDatabase(t *testing.T) *Database {
	t.Helper()
	database := connectRole(t, "radar", "radar_api")
	_ = database.Close(context.Background())
	return database
}

func assertEqual[T any](t *testing.T, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func newMigrator(t testing.TB, database *Database) Migrator {
	t.Helper()
	migrator, err := NewMigrator(database)
	if err != nil {
		t.Fatalf("migrator: %v", err)
	}
	return migrator
}
