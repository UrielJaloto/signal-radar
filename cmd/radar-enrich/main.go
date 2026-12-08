package main

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/classifier"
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
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-enrich"
	exitFailure      = 1
	exitInvalidUsage = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadEnrichSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS := buildClientTLS(settings.TLS)
	tracingCloser := startTracing(ctx, settings.Common, clientTLS)
	kafkaSettings := kafka.ConnectionSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, ProducerConnections: settings.Kafka.ProducerConnections, TLS: clientTLS}
	connection, err := kafka.NewConnection(kafkaSettings)
	exitOnError(err, exitFailure)
	cache := buildCache(settings.Redis, clientTLS)
	topics, producer := kafka.NewTopicNames(settings.Kafka.TopicPrefix), kafka.NewProducer(connection, tracing.NewPropagator())
	classifierRecorder, consumerRecorder := metrics.NewClassifierRecorder(registry), metrics.NewConsumerRecorder(registry)
	service := enrichment.NewService(enrichment.Dependencies{
		Cache: redis.NewClassificationCache(cache, crand.Reader), Classifier: buildClassifier(settings.Classifier, classifierRecorder),
		Publisher: kafka.NewEnrichedPublisher(producer, topics), DeadLetters: kafka.NewDeadLetterPublisher(producer, topics), Clock: systemClock,
	}, enrichment.EnrichmentSettings{Lease: settings.Classifier.Lease})
	replayer := deadletter.NewService(kafka.NewDeadLetterReader(kafkaSettings, topics), kafka.NewReplayPublisher(producer, topics))
	resources := []lifecycle.Resource{connection, cache}
	runner := buildRunner(settings.Common, lifecycle.RunDependencies{
		Resources: append([]lifecycle.Resource{tracingCloser}, resources...),
		Components: []lifecycle.Component{
			buildConsumer(settings, clientTLS, metrics.NewCountingEnricher(service, classifierRecorder, consumerRecorder), consumerRecorder, logger),
			buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
		},
		ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
	}, systemClock)
	controller := cli.NewController(os.Stderr, cli.NewRunCommand(runner), cli.WithResources(cli.NewReplayDeadLettersCommand(replayer, os.Stdout), connection))
	os.Exit(controller.Run(ctx, os.Args[1:]))
}

func buildClassifier(settings config.ClassifierSettings, recorder metrics.ClassifierRecorder) enrichment.Classifier {
	inner, err := classifier.NewClassifier(classifier.ClassifierSettings{
		Protocol: settings.Protocol, URL: settings.URL, Model: settings.Model, APIKey: settings.APIKey,
		Client: httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: settings.Timeout, WrapTransport: tracing.WrapHTTPTransport}),
	})
	exitOnError(err, exitFailure)
	var seed [32]byte
	_, _ = crand.Read(seed[:])
	resilient := classifier.NewResilientClassifier(inner, classifier.ResilienceSettings{
		Timeout: settings.Timeout, Concurrency: settings.Concurrency, Attempts: settings.Attempts, MaximumRetryAfter: settings.MaximumRetryAfter,
		QueueTimeout: settings.QueueTimeout, Jitter: resilience.NewJitter(rand.NewChaCha8(seed)),
	}, clock.NewClock())
	return metrics.NewTimingClassifier(resilient, recorder)
}

func buildConsumer(settings config.EnrichSettings, clientTLS *tls.Config, service consumer.SignalEnricher, recorder metrics.ConsumerRecorder, logger *slog.Logger) lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	reader := consumer.NewGroupReader(consumer.GroupSettings{
		Client: consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS},
		Group:  topics.PrefixName(executable), Topic: topics.Matched, Backoff: buildBackoff(settings.Common.Retry).CalculateDelay,
	}, consumer.NewEnrichHandler(service, settings.Classifier.Concurrency, recorder), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Batches: recorder, Logger: logger}, clock.NewClock())
	return schedule.NewTask("consumer", reader.Run)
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
