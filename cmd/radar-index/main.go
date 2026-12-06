package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	queryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/query/v1"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/logging"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/postgres"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/grpcapi"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-index"
	exitFailure      = 1
	exitInvalidUsage = 2
	purgeInterval    = time.Hour
	readinessTimeout = 2 * time.Second
)

var backoff = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadIndexSettings(config.NewReader(os.LookupEnv))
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
	recorder := metrics.NewConsumerRecorder(registry)
	service := indexing.NewService(metrics.NewCountingSignalRepository(postgres.NewSignalRepository(database), recorder), postgres.NewTransactionRunner(database), systemClock)
	components := []lifecycle.Component{
		buildConsumer(settings, clientTLS, service, recorder, logger),
		buildQueryServer(settings, service, logger),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "purge-signals", Interval: purgeInterval, Work: purgeWith(service), Clock: systemClock, Logger: logger}),
		buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, []lifecycle.Resource{database}),
	}
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources:  []lifecycle.Resource{schedule.NewCloser("tracing", stopTracing), database},
		Components: components, ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
		ShutdownTimeout: settings.Common.ShutdownTimeout, Backoff: backoff.CalculateDelay, Clock: systemClock,
	})
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConsumer(settings config.IndexSettings, clientTLS *tls.Config, service *indexing.Service, recorder metrics.ConsumerRecorder, logger *slog.Logger) lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	reader := consumer.NewGroupReader(consumer.GroupSettings{
		Client: consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS},
		Group:  topics.PrefixName(executable), Topic: topics.Enriched, Backoff: backoff.CalculateDelay,
	}, consumer.NewIndexHandler(service, recorder), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Logger: logger}, clock.NewClock())
	return schedule.NewTask("consumer", reader.Run)
}

func buildQueryServer(settings config.IndexSettings, service *indexing.Service, logger *slog.Logger) lifecycle.Component {
	serverTLS, err := mtls.BuildServerConfig(mtls.TLSFiles(settings.TLS), clock.NewClock())
	exitOnError(err, exitFailure)
	server := grpcapi.NewServer(serverTLS, logger, tracing.BuildGRPCServerOption())
	queryv1.RegisterSignalQueryServiceServer(server, grpcapi.NewQueryServer(service))
	runner := httpserver.NewGRPCRunner(clock.NewClock(), settings.Common.ShutdownTimeout)
	return schedule.NewTask("grpc", func(ctx context.Context) error { return runner.ListenAndRun(ctx, server, settings.GRPCAddress) })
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

func purgeWith(service *indexing.Service) func(context.Context) error {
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
