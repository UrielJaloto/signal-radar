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

	trendv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/trend/v1"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/logging"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/redis"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/grpcapi"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const (
	executable       = "radar-match"
	discoveryGroup   = "radar-match-discovery"
	exitFailure      = 1
	exitInvalidUsage = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadMatchSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS := buildClientTLS(settings.TLS)
	tracingCloser := startTracing(ctx, settings.Common, clientTLS)
	connection := buildKafkaConnection(settings.Kafka, clientTLS)
	cache := buildCache(settings.Redis, clientTLS)
	topics, producer, recorder := kafka.NewTopicNames(settings.Kafka.TopicPrefix), kafka.NewProducer(connection, tracing.NewPropagator()), metrics.NewConsumerRecorder(registry)
	trends := redis.NewTrendStore(cache, systemClock)
	matcher := matching.NewService(metrics.NewCountingMatchedPublisher(kafka.NewMatchedPublisher(producer, topics), recorder), trends, metrics.NewCountingWatchStore(state.NewWatchStore(), recorder), systemClock)
	spikes := trending.NewService(trends, metrics.NewCountingSpikePublisher(kafka.NewSpikePublisher(producer, topics), recorder), systemClock)
	resources := []lifecycle.Resource{connection, cache}
	runner := buildRunner(settings.Common, lifecycle.RunDependencies{
		Resources: append([]lifecycle.Resource{tracingCloser}, resources...),
		Components: append(buildConsumers(settings, clientTLS, producer, matcher, recorder, logger),
			schedule.NewTickerJob(schedule.TickerSettings{Name: "publish-spikes", Interval: settings.SpikeInterval, Work: spikes.PublishSpikes, Clock: systemClock, Logger: logger}),
			buildTrendServer(settings, spikes, logger),
			buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
		),
		ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
	}, systemClock)
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConsumers(settings config.MatchSettings, clientTLS *tls.Config, producer *kafka.Producer, matcher *matching.Service, recorder metrics.ConsumerRecorder, logger *slog.Logger) []lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS}
	watches := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: topics.Watches}, consumer.FollowWatches(matcher, recorder))
	reader := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable), Topic: topics.Raw, Backoff: buildBackoff(settings.Common.Retry).CalculateDelay, Gate: watches},
		consumer.NewMatchHandler(matcher, recorder), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Batches: recorder, Logger: logger}, clock.NewClock())
	catalog := discovery.NewTargetCatalog()
	targets := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: topics.Targets}, consumer.FollowTargets(catalog, recorder))
	candidates := discovery.NewService(discovery.Settings{}, discovery.Dependencies{Catalog: catalog, Publisher: kafka.NewTargetPublisher(producer, topics)})
	discoverer := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(discoveryGroup), Topic: topics.Raw, Backoff: buildBackoff(settings.Common.Retry).CalculateDelay, Gate: targets},
		consumer.NewDiscoveryHandler(candidates, recorder), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Batches: recorder, Logger: logger}, clock.NewClock())
	return []lifecycle.Component{
		schedule.NewTask("watches", watches.Run), schedule.NewTask("consumer", reader.Run),
		schedule.NewTask("targets", targets.Run), schedule.NewTask("discovery", discoverer.Run),
	}
}

func buildTrendServer(settings config.MatchSettings, spikes *trending.Service, logger *slog.Logger) lifecycle.Component {
	serverTLS, err := mtls.BuildServerConfig(mtls.TLSFiles(settings.TLS), clock.NewClock())
	exitOnError(err, exitFailure)
	server := grpcapi.NewServer(serverTLS, logger, tracing.BuildGRPCServerOption())
	trendv1.RegisterTrendServiceServer(server, grpcapi.NewTrendServer(spikes))
	runner := httpserver.NewGRPCRunner(clock.NewClock(), settings.Common.ShutdownTimeout)
	return httpserver.NewGRPCComponent(httpserver.GRPCComponentSettings{Name: "grpc", Runner: runner, Server: server, Address: settings.GRPCAddress})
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
