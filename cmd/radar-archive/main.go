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

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/logging"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/objectstore"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
)

const (
	executable       = "radar-archive"
	exitFailure      = 1
	exitInvalidUsage = 2
	readinessTimeout = 2 * time.Second
)

var backoff = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadArchiveSettings(config.NewReader(os.LookupEnv))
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
	store, err := objectstore.NewStore(objectstore.StoreSettings{EndpointURL: settings.ObjectStore.URL, Bucket: settings.ObjectStore.Bucket, Region: settings.ObjectStore.Region, TLS: clientTLS})
	exitOnError(err, exitFailure)
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	service := archiving.NewService(archiving.Dependencies{
		Batches: state.NewBatchStore(), Writer: metrics.NewCountingObjectWriter(store, metrics.NewDeliveryRecorder(registry)), Reader: store,
		Publisher: kafka.NewReplayPublisher(kafka.NewProducer(connection, tracing.NewPropagator()), topics), Clock: systemClock,
	}, archiving.BatchSettings(settings.Batch))
	resources := []lifecycle.Resource{connection, store}
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources: append([]lifecycle.Resource{schedule.NewCloser("tracing", stopTracing)}, resources...),
		Components: []lifecycle.Component{
			buildConsumer(settings, clientTLS, service, metrics.NewConsumerRecorder(registry), logger),
			buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
		},
		ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
		ShutdownTimeout:   settings.Common.ShutdownTimeout, Backoff: backoff.CalculateDelay, Clock: systemClock,
	})
	controller := cli.NewController(os.Stderr, cli.NewRunCommand(runner), cli.WithResources(cli.NewReplayArchiveCommand(service, os.Stdout), connection, store))
	os.Exit(controller.Run(ctx, os.Args[1:]))
}

func buildConsumer(settings config.ArchiveSettings, clientTLS *tls.Config, service *archiving.Service, recorder metrics.ConsumerRecorder, logger *slog.Logger) lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	reader := consumer.NewGroupReader(consumer.GroupSettings{
		Client: consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS},
		Group:  topics.PrefixName(executable), Topic: topics.Raw, Backoff: backoff.CalculateDelay,
	}, consumer.NewArchiveHandler(service), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Logger: logger}, clock.NewClock())
	return schedule.NewTask("consumer", reader.Run)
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
