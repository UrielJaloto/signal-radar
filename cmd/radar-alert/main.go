package main

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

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
	readinessTimeout = 2 * time.Second
)

var backoff = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadAlertSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	systemClock, registry, shutdown := clock.NewClock(), metrics.NewRegistry(), state.NewShutdownState()
	logger := logging.NewLogger(logging.LoggerSettings{Writer: os.Stdout, Level: settings.Common.LogLevel, Executable: executable, ReadSpanIDs: tracing.ReadSpanIDs})
	clientTLS, err := mtls.BuildClientConfig(mtls.TLSFiles(settings.TLS))
	exitOnError(err, exitFailure)
	stopTracing, err := tracing.StartProvider(ctx, tracing.ProviderSettings{Endpoint: settings.Common.Tracing.FormatEndpoint(), Executable: executable, TLS: clientTLS})
	exitOnError(err, exitFailure)
	connection, err := kafka.NewConnection(kafka.ConnectionSettings{
		Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, TLS: clientTLS,
	})
	exitOnError(err, exitFailure)
	database, err := postgres.NewDatabase(postgres.DatabaseSettings{
		URL: settings.Database.URL, Password: settings.Database.Password, TLS: clientTLS, MaximumConnections: settings.Database.MaximumConnections,
		StatementTimeout: settings.Database.StatementTimeout, ConnectionLifetime: settings.Database.ConnectionLifetime,
	})
	exitOnError(err, exitFailure)
	sender, err := webhookhttp.NewSender(webhookhttp.SenderSettings{Timeout: settings.Webhook.Timeout, AllowedPrefixes: settings.Webhook.AllowedCIDRs, CAFile: settings.Webhook.CAFile}, systemClock)
	exitOnError(err, exitFailure)
	transport, err := secret.NewCipher(settings.SecretTransportKey, secret.PurposeRuleSecretTransport, crand.Reader)
	exitOnError(err, exitFailure)
	deliveries, topics := postgres.NewDeliveryRepository(database), kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	service := alerting.NewService(alerting.Dependencies{
		Deliveries: deliveries, Sender: metrics.NewCountingWebhookSender(sender, metrics.NewDeliveryRecorder(registry)),
		Failures: kafka.NewRuleFailurePublisher(kafka.NewProducer(connection, tracing.NewPropagator()), topics, systemClock),
		Rules:    state.NewRuleStore(), Stamper: identifier.NewStamper(systemClock, crand.Reader),
	}, alerting.AlertingSettings{MaximumAttempts: settings.Webhook.MaximumAttempts, WebhookTimeout: settings.Webhook.Timeout})
	resources := []lifecycle.Resource{connection, database}
	components := append(buildConsumers(settings, clientTLS, service, consumer.NewRuleChangeDecoder(transport), logger, metrics.NewConsumerRecorder(registry)),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "deliver-due", Interval: settings.Delivery.Interval, Work: deliverWith(service, settings.Delivery.Workers), Clock: systemClock, Logger: logger}),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "report-failing-rules", Interval: settings.Delivery.RuleFailureInterval, Work: reportWith(service), Clock: systemClock, Logger: logger}),
		buildDeliveryServer(settings, deliverylog.NewService(deliveries, postgres.NewTransactionRunner(database)), logger),
		buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
	)
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources:  append([]lifecycle.Resource{schedule.NewCloser("tracing", stopTracing)}, resources...),
		Components: components, ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
		ShutdownTimeout: settings.Common.ShutdownTimeout, Backoff: backoff.CalculateDelay, Clock: systemClock,
	})
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConsumers(settings config.AlertSettings, clientTLS *tls.Config, service *alerting.Service, decoder consumer.RuleChangeDecoder, logger *slog.Logger, recorder metrics.ConsumerRecorder) []lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS}
	observers := consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Logger: logger}
	rules := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: topics.AlertRules}, decoder.FollowRules(service, recorder))
	signals := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable), Topic: topics.Enriched, Backoff: backoff.CalculateDelay, Gate: rules},
		consumer.NewAlertHandler(service, recorder), observers, clock.NewClock())
	spikes := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable + "-spikes"), Topic: topics.Spikes, Backoff: backoff.CalculateDelay, Gate: rules},
		consumer.NewSpikeHandler(service, recorder), observers, clock.NewClock())
	return []lifecycle.Component{schedule.NewTask("rules", rules.Run), schedule.NewTask("consumer", signals.Run), schedule.NewTask("spikes", spikes.Run)}
}

func buildDeliveryServer(settings config.AlertSettings, deliveries *deliverylog.Service, logger *slog.Logger) lifecycle.Component {
	serverTLS, err := mtls.BuildServerConfig(mtls.TLSFiles(settings.TLS), clock.NewClock())
	exitOnError(err, exitFailure)
	server := grpcapi.NewServer(serverTLS, logger, tracing.BuildGRPCServerOption())
	deliveryv1.RegisterDeliveryServiceServer(server, grpcapi.NewDeliveryServer(deliveries))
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

func deliverWith(service *alerting.Service, workers int) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := service.DeliverDue(ctx, workers)
		return err
	}
}

func reportWith(service *alerting.Service) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := service.ReportFailingRules(ctx)
		return err
	}
}

func exitOnError(err error, code int) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}
