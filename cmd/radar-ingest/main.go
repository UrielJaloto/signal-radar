package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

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
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-ingest"
	exitFailure      = 1
	exitInvalidUsage = 2
	probeLease       = "target-probe"
)

type discoveryWiring struct {
	documents []*source.DocumentConnector
	producer  *kafka.Producer
	topics    kafka.TopicNames
	cache     *redis.Connection
	clientTLS *tls.Config
	skips     metrics.ConsumerRecorder
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadIngestSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS := buildClientTLS(settings.TLS)
	tracingCloser := startTracing(ctx, settings.Common, clientTLS)
	connection := buildKafkaConnection(settings.Kafka, clientTLS)
	cache := buildCache(settings.Redis, clientTLS)
	recorder, topics, producer := metrics.NewIngestRecorder(registry), kafka.NewTopicNames(settings.Kafka.TopicPrefix), kafka.NewProducer(connection, tracing.NewPropagator())
	connectors := buildConnectors(settings, cache, recorder, logger)
	resources := []lifecycle.Resource{connection, cache}
	services := ingestion.NewServices(connectors.Connectors, settings.Sources.Sources, ingestion.ServiceDependencies{
		Publisher: kafka.NewRawPublisher(producer, topics, systemClock, recorder), Cursors: redis.NewCursorStore(cache), Clock: systemClock, CursorInterval: settings.CursorInterval,
	})
	components := append(
		schedule.NewRestartingJobs(services, schedule.RestartGroupSettings{Prefix: "source:", Backoff: buildBackoff(settings.Common.Retry), Clock: systemClock, Logger: logger}),
		buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
	)
	components = append(components, buildDiscovery(settings, discoveryWiring{
		documents: connectors.Documents, producer: producer, topics: topics, cache: cache, clientTLS: clientTLS, skips: metrics.NewConsumerRecorder(registry),
	}, logger)...)
	runner := buildRunner(settings.Common, lifecycle.RunDependencies{
		Resources:  append([]lifecycle.Resource{tracingCloser}, resources...),
		Components: components, ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
	}, systemClock)
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConnectors(settings config.IngestSettings, cache *redis.Connection, recorder metrics.IngestRecorder, logger *slog.Logger) source.ConnectorSet {
	dialer := httpclient.NewGuardedDialer(httpclient.NewGuard(nil), net.DefaultResolver)
	return source.NewConnectorSet(settings.Sources, settings.Targets, source.ConnectorDependencies{
		Polling: source.PollingDependencies{
			Client: httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: settings.SourceTimeout, WrapTransport: tracing.WrapHTTPTransport}),
			Clock:  clock.NewClock(), Drops: recorder, Failures: recorder, Logger: logger,
		},
		GuardedClient: httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: settings.SourceTimeout, DialContext: dialer.DialContext, WrapTransport: tracing.WrapHTTPTransport}),
		Backoff:       buildBackoff(settings.Common.Retry), Seen: redis.NewFeedItemStore(cache), History: redis.NewDocumentHistoryStore(cache),
	})
}

func buildDiscovery(settings config.IngestSettings, wiring discoveryWiring, logger *slog.Logger) []lifecycle.Component {
	targets, systemClock := settings.Targets, clock.NewClock()
	catalog := discovery.NewTargetCatalog()
	lease := redis.NewLease(wiring.cache, probeLease, targets.Probe.Interval)
	router := source.NewDocumentRouter(wiring.documents, targets.Documents, catalog)
	prober := discovery.NewService(discovery.Settings{ProbeRate: targets.Probe.Rate, MaximumActive: targets.Probe.MaximumActiveTargets}, discovery.Dependencies{
		Catalog: catalog, Publisher: kafka.NewTargetPublisher(wiring.producer, wiring.topics), Lease: lease,
		Prober: router, Clock: systemClock,
	})
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: wiring.clientTLS}
	reader := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: wiring.topics.Targets}, consumer.FollowTargets(catalog, wiring.skips))
	return []lifecycle.Component{
		schedule.NewTask("targets", reader.Run),
		schedule.NewTask("probe-lease", lease.ReleaseOnShutdown),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "route-targets", Interval: targets.DocumentPollInterval, Work: router.RouteTargets, Clock: systemClock, Logger: logger}),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "probe-targets", Interval: targets.Probe.Interval, Work: prober.ProbeCandidates, Clock: systemClock, Logger: logger}),
	}
}

func buildProbe(common config.CommonSettings, files config.TLSSettings, metricsHandler http.Handler, shutdown *state.ShutdownState, resources []lifecycle.Resource) lifecycle.Component {
	probeTLS, err := mtls.BuildProbeServerConfig(mtls.TLSFiles(files), clock.NewClock())
	exitOnError(err, exitFailure)
	handler := probe.NewHandler(probe.ProbeDependencies{
		Metrics: metricsHandler, CheckTimeout: common.ReadinessTimeout, Profiling: common.ProbeProfiling,
		Checks: probe.BuildReadinessChecks(shutdown.CheckNotDraining, resources),
	})
	server := httpserver.NewHTTPServer(common.ProbeAddress, handler, httpserver.BuildDefaultHTTPServerSettings())
	return httpserver.NewHTTPComponent(httpserver.HTTPComponentSettings{Name: "probe", Server: server, TLS: probeTLS, ShutdownTimeout: common.ShutdownTimeout})
}

func exitOnError(err error, code int) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}

func buildBackoff(retry config.RetrySettings) resilience.BackoffSettings {
	return resilience.BackoffSettings{BaseDelay: retry.BaseDelay, MaximumDelay: retry.MaximumDelay}
}

func buildClientTLS(files config.TLSSettings) *tls.Config {
	clientTLS, err := mtls.BuildClientConfig(mtls.TLSFiles(files))
	exitOnError(err, exitFailure)
	return clientTLS
}

func startTracing(ctx context.Context, common config.CommonSettings, clientTLS *tls.Config) lifecycle.Resource {
	stopTracing, err := tracing.StartProvider(ctx, tracing.ProviderSettings{Endpoint: common.Tracing.FormatEndpoint(), Executable: executable, TLS: clientTLS})
	exitOnError(err, exitFailure)
	return schedule.NewCloser("tracing", stopTracing)
}

func buildKafkaConnection(settings config.KafkaSettings, clientTLS *tls.Config) *kafka.Connection {
	connection, err := kafka.NewConnection(buildKafkaSettings(settings, clientTLS))
	exitOnError(err, exitFailure)
	return connection
}

func buildCache(settings config.RedisSettings, clientTLS *tls.Config) *redis.Connection {
	cache, err := redis.NewConnection(redis.ConnectionSettings{
		URL: settings.URL, Username: settings.Username, Password: settings.Password, TLS: clientTLS,
		DialTimeout: settings.DialTimeout, CommandTimeout: settings.CommandTimeout, PoolSize: settings.PoolSize,
	})
	exitOnError(err, exitFailure)
	return cache
}

func buildRunner(common config.CommonSettings, dependencies lifecycle.RunDependencies, systemClock clock.Clock) *lifecycle.Service {
	dependencies.ShutdownTimeout, dependencies.Backoff, dependencies.Clock = common.ShutdownTimeout, buildBackoff(common.Retry).CalculateDelay, systemClock
	return lifecycle.NewService(dependencies)
}

func buildKafkaSettings(settings config.KafkaSettings, clientTLS *tls.Config) kafka.ConnectionSettings {
	return kafka.ConnectionSettings{
		Brokers: settings.Brokers, ClientID: executable, Username: settings.Username, Password: settings.Password, TLS: clientTLS,
		MaximumBufferedRecords: settings.MaximumBufferedRecords, ProducerLinger: settings.ProducerLinger, Compression: settings.Compression, ProducerConnections: settings.ProducerConnections,
	}
}
