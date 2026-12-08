package main

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	deliveryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/delivery/v1"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/identifier"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/logging"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/postgres"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/webhookhttp"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/grpcapi"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/deliverylog"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-alert"
	exitFailure      = 1
	exitInvalidUsage = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadAlertSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS := buildClientTLS(settings.TLS)
	tracingCloser := startTracing(ctx, settings.Common, clientTLS)
	connection := buildKafkaConnection(settings.Kafka, clientTLS)
	database := buildDatabase(settings.Database, clientTLS)
	deliveries, topics := postgres.NewDeliveryRepository(database), kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	service := alerting.NewService(alerting.Dependencies{
		Deliveries: deliveries, Sender: metrics.NewCountingWebhookSender(buildSender(settings.Webhook, systemClock), metrics.NewDeliveryRecorder(registry)),
		Failures: kafka.NewRuleFailurePublisher(kafka.NewProducer(connection, tracing.NewPropagator()), topics, systemClock),
		Rules:    state.NewRuleStore(), Stamper: identifier.NewStamper(systemClock, crand.Reader),
	}, alerting.AlertingSettings{MaximumAttempts: settings.Webhook.MaximumAttempts, WebhookTimeout: settings.Webhook.Timeout, DeliveryLimit: settings.Delivery.Workers})
	resources := []lifecycle.Resource{connection, database}
	components := append(buildConsumers(settings, clientTLS, service, consumer.NewRuleChangeDecoder(buildCipher(settings.SecretTransportKey, secret.PurposeRuleSecretTransport)), logger, metrics.NewConsumerRecorder(registry)),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "deliver-due", Interval: settings.Delivery.Interval, Work: service.DeliverDue, Clock: systemClock, Logger: logger}),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "report-failing-rules", Interval: settings.Delivery.RuleFailureInterval, Work: service.ReportFailingRules, Clock: systemClock, Logger: logger}),
		buildDeliveryServer(settings, deliverylog.NewService(deliveries, postgres.NewTransactionRunner(database)), logger),
		buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
	)
	runner := buildRunner(settings.Common, lifecycle.RunDependencies{
		Resources:  append([]lifecycle.Resource{tracingCloser}, resources...),
		Components: components, ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
	}, systemClock)
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConsumers(settings config.AlertSettings, clientTLS *tls.Config, service *alerting.Service, decoder consumer.RuleChangeDecoder, logger *slog.Logger, recorder metrics.ConsumerRecorder) []lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS}
	observers := consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Batches: recorder, Logger: logger}
	rules := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: topics.AlertRules}, decoder.FollowRules(service, recorder))
	signals := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable), Topic: topics.Enriched, Backoff: buildBackoff(settings.Common.Retry).CalculateDelay, Gate: rules},
		consumer.NewAlertHandler(service, recorder), observers, clock.NewClock())
	spikes := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable + "-spikes"), Topic: topics.Spikes, Backoff: buildBackoff(settings.Common.Retry).CalculateDelay, Gate: rules},
		consumer.NewSpikeHandler(service, recorder), observers, clock.NewClock())
	return []lifecycle.Component{schedule.NewTask("rules", rules.Run), schedule.NewTask("consumer", signals.Run), schedule.NewTask("spikes", spikes.Run)}
}

func buildDeliveryServer(settings config.AlertSettings, deliveries *deliverylog.Service, logger *slog.Logger) lifecycle.Component {
	serverTLS, err := mtls.BuildServerConfig(mtls.TLSFiles(settings.TLS), clock.NewClock())
	exitOnError(err, exitFailure)
	server := grpcapi.NewServer(serverTLS, logger, tracing.BuildGRPCServerOption())
	deliveryv1.RegisterDeliveryServiceServer(server, grpcapi.NewDeliveryServer(deliveries))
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

func buildDatabase(settings config.DatabaseSettings, clientTLS *tls.Config) *postgres.Database {
	database, err := postgres.NewDatabase(postgres.DatabaseSettings{
		URL: settings.URL, Password: settings.Password, TLS: clientTLS, MaximumConnections: settings.MaximumConnections,
		StatementTimeout: settings.StatementTimeout, ConnectionLifetime: settings.ConnectionLifetime,
	})
	exitOnError(err, exitFailure)
	return database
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

func buildSender(settings config.WebhookSettings, systemClock clock.Clock) *webhookhttp.Sender {
	sender, err := webhookhttp.NewSender(webhookhttp.SenderSettings{Timeout: settings.Timeout, AllowedPrefixes: settings.AllowedCIDRs, CAFile: settings.CAFile, Resolver: net.DefaultResolver}, systemClock)
	exitOnError(err, exitFailure)
	return sender
}

func buildCipher(key []byte, purpose string) secret.Cipher {
	cipher, err := secret.NewCipher(key, purpose, crand.Reader)
	exitOnError(err, exitFailure)
	return cipher
}
