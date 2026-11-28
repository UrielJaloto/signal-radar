package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

const (
	dependencyName      = "postgres"
	requiredSSLMode     = "verify-full"
	healthCheckPeriod   = 30 * time.Second
	connectionClass     = "08"
	uniqueViolation     = "23505"
	foreignKeyMissing   = "23503"
	statementTimeoutKey = "statement_timeout"
)

var (
	ErrPlainTextConnection = errors.New("database url must use sslmode=verify-full")
	unavailableCodes       = []string{"57P01", "57P02", "57P03", "53300"}
)

type DatabaseSettings struct {
	URL                string
	Password           string
	TLS                *tls.Config
	MaximumConnections int
	StatementTimeout   time.Duration
	ConnectionLifetime time.Duration
}

type Database struct {
	pool *pgxpool.Pool
}

type querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, arguments ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, arguments ...any) pgx.Row
}

func NewDatabase(settings DatabaseSettings) (*Database, error) {
	config, err := buildPoolConfig(settings)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("creating database pool: %w", err)
	}
	return &Database{pool: pool}, nil
}

func buildPoolConfig(settings DatabaseSettings) (*pgxpool.Config, error) {
	address, err := url.Parse(settings.URL)
	if err != nil {
		return nil, fmt.Errorf("parsing database url: %w", err)
	}
	if address.Query().Get("sslmode") != requiredSSLMode {
		return nil, ErrPlainTextConnection
	}
	config, err := pgxpool.ParseConfig(settings.URL)
	if err != nil {
		return nil, fmt.Errorf("parsing database url: %w", err)
	}
	clientConfig := settings.TLS.Clone()
	clientConfig.ServerName = config.ConnConfig.Host
	config.ConnConfig.TLSConfig, config.ConnConfig.Fallbacks = clientConfig, nil
	config.ConnConfig.Password = settings.Password
	config.ConnConfig.RuntimeParams[statementTimeoutKey] = strconv.FormatInt(settings.StatementTimeout.Milliseconds(), 10)
	config.ConnConfig.Tracer = queryTracer{}
	config.MaxConns = int32(settings.MaximumConnections)
	config.MaxConnLifetime, config.HealthCheckPeriod = settings.ConnectionLifetime, healthCheckPeriod
	return config, nil
}

func (d *Database) Name() string {
	return dependencyName
}

func (d *Database) Open(ctx context.Context) error {
	return wrapError("pinging database", d.pool.Ping(ctx))
}

func (d *Database) Close(context.Context) error {
	d.pool.Close()
	return nil
}

func selectQuerier(ctx context.Context, database *Database) querier {
	if scope, isScoped := readScope(ctx); isScoped {
		return scope.transaction
	}
	return database.pool
}

func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	wrapped := fmt.Errorf("%s: %w", operation, err)
	if isUnavailable(err) {
		return &resilience.UnavailableError{Dependency: dependencyName, Cause: wrapped}
	}
	return wrapped
}

func isUnavailable(err error) bool {
	var connectError *pgconn.ConnectError
	var networkError net.Error
	if errors.As(err, &connectError) || errors.As(err, &networkError) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var databaseError *pgconn.PgError
	if !errors.As(err, &databaseError) {
		return false
	}
	return databaseError.Code[:2] == connectionClass || slices.Contains(unavailableCodes, databaseError.Code)
}

func readErrorCode(err error) string {
	var databaseError *pgconn.PgError
	if errors.As(err, &databaseError) {
		return databaseError.Code
	}
	return ""
}
