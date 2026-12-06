package main

import (
	"context"
	crand "crypto/rand"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/logging"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/oidc"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/postgres"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/redis"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-api"
	exitFailure      = 1
	exitInvalidUsage = 2
	readinessTimeout = 2 * time.Second
	livePingInterval = 30 * time.Second
	liveWriteTimeout = 10 * time.Second
)

var backoff = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadAPISettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS, err := mtls.BuildClientConfig(mtls.TLSFiles(settings.TLS))
	exitOnError(err, exitFailure)
	stopTracing, err := tracing.StartProvider(ctx, tracing.ProviderSettings{Endpoint: settings.Common.Tracing.FormatEndpoint(), Executable: executable, TLS: clientTLS})
	exitOnError(err, exitFailure)
	database, err := postgres.NewDatabase(postgres.DatabaseSettings{
		URL: settings.Database.URL, Password: settings.Database.Password, TLS: clientTLS, MaximumConnections: settings.Database.MaximumConnections,
		StatementTimeout: settings.Database.StatementTimeout, ConnectionLifetime: settings.Database.ConnectionLifetime,
	})
	exitOnError(err, exitFailure)
	cache, err := redis.NewConnection(redis.ConnectionSettings{
		URL: settings.Redis.URL, Username: settings.Redis.Username, Password: settings.Redis.Password, TLS: clientTLS,
		DialTimeout: settings.Redis.DialTimeout, CommandTimeout: settings.Redis.CommandTimeout, PoolSize: settings.Redis.PoolSize,
	})
	exitOnError(err, exitFailure)
	provider := oidc.NewProvider(oidc.ProviderSettings{
		IssuerURL: settings.OIDC.IssuerURL, ClientID: settings.OIDC.ClientID, ClientSecret: settings.OIDC.ClientSecret, RedirectURL: settings.OIDC.RedirectURL,
		PostLogoutRedirectURL: settings.HTTP.PublicURL + "/", Audience: settings.OIDC.ClientID, Clock: systemClock,
	})
	publisher, err := kafka.NewEventPublisher(kafka.ConnectionSettings{
		Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, TLS: clientTLS,
	}, kafka.NewTopicNames(settings.Kafka.TopicPrefix), tracing.NewPropagator())
	exitOnError(err, exitFailure)
	wired := buildServices(settings, database, cache, provider, publisher)
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources: []lifecycle.Resource{schedule.NewCloser("tracing", stopTracing), database, cache, provider, schedule.NewCloser("outbox-publisher", publisher.Close)},
		Components: append(buildConsumers(settings, clientTLS, wired, metrics.NewConsumerRecorder(registry), logger),
			buildHTTPServer(settings, wired, cache, metrics.NewHTTPRecorder(registry), logger),
			schedule.NewRestartingJob(schedule.RestartSettings{Name: "outbox", Work: wired.outbox.RelayEvents, Backoff: backoff, Clock: systemClock, Logger: logger}),
			schedule.NewTickerJob(schedule.TickerSettings{Name: "purge-idempotency", Interval: settings.HTTP.IdempotencyPurgeInterval, Work: purgeWith(wired.idempotency), Clock: systemClock, Logger: logger}),
			buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, []lifecycle.Resource{provider}),
		),
		ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
		ShutdownTimeout:   settings.Common.ShutdownTimeout, Backoff: backoff.CalculateDelay, Clock: systemClock,
	})
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildProbe(common config.CommonSettings, files config.TLSSettings, metricsHandler http.Handler, shutdown *state.ShutdownState, resources []lifecycle.Resource) lifecycle.Component {
	probeTLS, err := mtls.BuildProbeServerConfig(mtls.TLSFiles(files), clock.NewClock())
	exitOnError(err, exitFailure)
	checks := []probe.ReadinessCheck{{Name: "shutdown", Check: shutdown.CheckNotDraining}}
	for _, resource := range resources {
		checks = append(checks, probe.ReadinessCheck{Name: resource.Name(), Check: resource.Open})
	}
	handler := probe.NewHandler(probe.ProbeDependencies{Metrics: metricsHandler, CheckTimeout: readinessTimeout, Checks: checks, Profiling: common.ProbeProfiling})
	server := httpserver.NewHTTPServer(common.ProbeAddress, handler, httpserver.BuildDefaultHTTPServerSettings())
	return schedule.NewTask("probe", func(ctx context.Context) error {
		return httpserver.RunHTTPS(ctx, server, probeTLS, common.ShutdownTimeout)
	})
}

func buildCipher(key []byte, purpose string) secret.Cipher {
	cipher, err := secret.NewCipher(key, purpose, crand.Reader)
	exitOnError(err, exitFailure)
	return cipher
}

func purgeWith(service *idempotency.Service) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := service.PurgeExpired(ctx)
		return err
	}
}

func exitOnError(err error, code int) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}
