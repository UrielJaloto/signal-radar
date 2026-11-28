package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

func buildSettings(address string) DatabaseSettings {
	return DatabaseSettings{
		URL: address, Password: "secret", TLS: &tls.Config{MinVersion: tls.VersionTLS12},
		MaximumConnections: 5, StatementTimeout: 7 * time.Second, ConnectionLifetime: 10 * time.Minute,
	}
}

func TestNewDatabase_RefusesPlainText(t *testing.T) {
	if _, err := NewDatabase(buildSettings("postgres://radar_api@localhost:15432/radar?sslmode=disable")); !errors.Is(err, ErrPlainTextConnection) {
		t.Fatalf("error = %v, want %v", err, ErrPlainTextConnection)
	}
}

func TestNewDatabase_InvalidURL(t *testing.T) {
	if _, err := NewDatabase(buildSettings("postgres://%")); err == nil {
		t.Fatal("invalid url accepted")
	}
	if _, err := NewDatabase(buildSettings("postgres://localhost:99999999/radar?sslmode=verify-full")); err == nil {
		t.Fatal("invalid port accepted")
	}
}

func TestNewDatabase_AppliesSettings(t *testing.T) {
	config, err := buildPoolConfig(buildSettings("postgres://radar_api@localhost:15432/radar?sslmode=verify-full"))
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if config.MaxConnLifetime != 10*time.Minute || config.ConnConfig.RuntimeParams["statement_timeout"] != "7000" || config.MaxConns != 5 {
		t.Fatalf("config = %+v", config)
	}
	if config.ConnConfig.TLSConfig.ServerName != "localhost" || config.ConnConfig.Password != "secret" || len(config.ConnConfig.Fallbacks) != 0 {
		t.Fatalf("connection config = %+v", config.ConnConfig)
	}
	database, err := NewDatabase(buildSettings("postgres://radar_api@localhost:15432/radar?sslmode=verify-full"))
	if err != nil || database.Name() != "postgres" || database.Close(context.Background()) != nil {
		t.Fatalf("database = %v, error = %v", database, err)
	}
}

func TestQueryTracer_TraceQueryStart_SpanName(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	tracer := queryTracer{}
	ctx := tracer.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "select 1 where $1 = 'secret'", Args: []any{"secret"}})
	tracer.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	tracer.TraceQueryEnd(context.Background(), nil, pgx.TraceQueryEndData{})
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "SELECT" || len(spans[0].Attributes()) != 0 {
		t.Fatalf("spans = %v", spans)
	}
	if name := buildSpanName("  "); name != "QUERY" {
		t.Fatalf("name = %s", name)
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestWrapError_Cases(t *testing.T) {
	var networkError net.Error = timeoutError{}
	cases := []struct {
		name          string
		err           error
		isUnavailable bool
	}{
		{name: "network", err: networkError, isUnavailable: true},
		{name: "deadline", err: context.DeadlineExceeded, isUnavailable: true},
		{name: "connection class", err: &pgconn.PgError{Code: "08006"}, isUnavailable: true},
		{name: "admin shutdown", err: &pgconn.PgError{Code: "57P01"}, isUnavailable: true},
		{name: "unique violation", err: &pgconn.PgError{Code: "23505"}},
		{name: "plain", err: io.ErrUnexpectedEOF},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var unavailable *resilience.UnavailableError
			err := wrapError("querying", testCase.err)
			if errors.As(err, &unavailable) != testCase.isUnavailable || !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v", err)
			}
		})
	}
	if wrapError("querying", nil) != nil || readErrorCode(io.EOF) != "" || readErrorCode(&pgconn.PgError{Code: "23505"}) != "23505" {
		t.Fatal("wrapError or readErrorCode misbehaved")
	}
}

func TestTransactionRunner_LockTenant_OutsideRun(t *testing.T) {
	if err := NewTransactionRunner(nil).LockTenant(context.Background()); !errors.Is(err, ErrNoTenantScope) {
		t.Fatalf("error = %v, want %v", err, ErrNoTenantScope)
	}
}

func TestNewDatabase_RefusesZeroConnections(t *testing.T) {
	settings := buildSettings("postgres://radar_api@localhost:15432/radar?sslmode=verify-full")
	settings.MaximumConnections = 0
	if _, err := NewDatabase(settings); err == nil {
		t.Fatal("pool with zero connections was created")
	}
}

func TestSelectQuerier_Cases(t *testing.T) {
	database, err := NewDatabase(buildSettings("postgres://radar_api@localhost:15432/radar?sslmode=verify-full"))
	if err != nil {
		t.Fatalf("database: %v", err)
	}
	if selectQuerier(context.Background(), database) != database.pool {
		t.Fatal("unscoped querier is not the pool")
	}
	scoped := context.WithValue(context.Background(), scopeKey{}, tenantScope{tenantID: "t1"})
	if selectQuerier(scoped, database) != nil {
		t.Fatal("scoped querier is not the transaction")
	}
}
