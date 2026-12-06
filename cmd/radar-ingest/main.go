package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/logging"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/redis"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/source"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-ingest"
	exitFailure      = 1
	exitInvalidUsage = 2
	readinessTimeout = 2 * time.Second
	sourceTimeout    = 30 * time.Second
)

var backoff = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadIngestSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS, err := mtls.BuildClientConfig(mtls.TLSFiles(settings.TLS))
	exitOnError(err, exitFailure)
	stopTracing, err := tracing.StartProvider(ctx, tracing.ProviderSettings{Endpoint: settings.Common.Tracing.FormatEndpoint(), Executable: executable, TLS: clientTLS})
	exitOnError(err, exitFailure)
	connection, err := kafka.NewConnection(kafka.ConnectionSettings{
		Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, ProducerConnections: settings.Kafka.ProducerConnections, TLS: clientTLS,
	})
	exitOnError(err, exitFailure)
	cache, err := redis.NewConnection(redis.ConnectionSettings{
		URL: settings.Redis.URL, Username: settings.Redis.Username, Password: settings.Redis.Password, TLS: clientTLS,
		DialTimeout: settings.Redis.DialTimeout, CommandTimeout: settings.Redis.CommandTimeout, PoolSize: settings.Redis.PoolSize,
	})
	exitOnError(err, exitFailure)
	recorder := metrics.NewIngestRecorder(registry)
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	publisher := kafka.NewRawPublisher(kafka.NewProducer(connection, tracing.NewPropagator()), topics, systemClock, recorder)
	connectors := buildConnectors(settings.Sources, cache, recorder, logger)
	resources := []lifecycle.Resource{connection, cache}
	components := []lifecycle.Component{buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources)}
	for _, name := range settings.Sources.Sources {
		service := ingestion.NewService(connectors[name], publisher, redis.NewCursorStore(cache), systemClock, settings.CursorInterval)
		components = append(components, schedule.NewRestartingJob(schedule.RestartSettings{
			Name: "source:" + name, Work: service.RunConnector, Backoff: backoff, Clock: systemClock, Logger: logger,
		}))
	}
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources:  append([]lifecycle.Resource{schedule.NewCloser("tracing", stopTracing)}, resources...),
		Components: components, ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
		ShutdownTimeout: settings.Common.ShutdownTimeout, Backoff: backoff.CalculateDelay, Clock: systemClock,
	})
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConnectors(settings config.SourceSettings, cache *redis.Connection, recorder metrics.IngestRecorder, logger *slog.Logger) map[string]ingestion.Connector {
	systemClock := clock.NewClock()
	polling := source.PollingDependencies{
		Client: httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: sourceTimeout, WrapTransport: tracing.WrapHTTPTransport}),
		Clock:  systemClock, Drops: recorder, Failures: recorder, Logger: logger,
	}
	return map[string]ingestion.Connector{
		"bluesky":    source.NewJetstreamConnector(source.JetstreamSettings{URLs: settings.JetstreamURLs, IdleTimeout: settings.JetstreamIdleTimeout}, systemClock, backoff, recorder, logger),
		"hackernews": source.NewHackerNewsConnector(source.HackerNewsSettings{BaseURL: settings.HackerNewsBaseURL, PollInterval: settings.HackerNewsPollInterval}, polling),
		"github":     source.NewGitHubConnector(source.GitHubSettings{BaseURL: settings.GitHubBaseURL, PollInterval: settings.GitHubPollInterval, Token: settings.GitHubToken}, polling),
		"feed":       source.NewFeedConnector(source.FeedSettings{URLs: settings.FeedURLs, PollInterval: settings.FeedPollInterval}, polling, redis.NewFeedItemStore(cache)),
	}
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

func exitOnError(err error, code int) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}
