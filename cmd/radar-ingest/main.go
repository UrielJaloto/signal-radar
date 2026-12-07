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
	"time"

	domainsignal "github.com/UrielJaloto/signal-radar/internal/domain/signal"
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
	readinessTimeout = 2 * time.Second
	sourceTimeout    = 30 * time.Second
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
	producer := kafka.NewProducer(connection, tracing.NewPropagator())
	connectors, documents := buildConnectors(settings, cache, recorder, logger)
	resources := []lifecycle.Resource{connection, cache}
	publisher := kafka.NewRawPublisher(producer, topics, systemClock, recorder)
	services := ingestion.NewServices(connectors, settings.Sources.Sources, ingestion.ServiceDependencies{
		Publisher: publisher, Cursors: redis.NewCursorStore(cache), Clock: systemClock, CursorInterval: settings.CursorInterval,
	})
	components := append(
		schedule.NewRestartingJobs(services, schedule.RestartGroupSettings{Prefix: "source:", Backoff: backoff, Clock: systemClock, Logger: logger}),
		buildProbe(settings.Common, settings.TLS, metrics.BuildHandler(registry), shutdown, resources),
	)
	components = append(components, buildDiscovery(settings, discoveryWiring{
		documents: documents, producer: producer, topics: topics, cache: cache, clientTLS: clientTLS, skips: metrics.NewConsumerRecorder(registry),
	}, logger)...)
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources:  append([]lifecycle.Resource{schedule.NewCloser("tracing", stopTracing)}, resources...),
		Components: components, ShutdownNotifiers: []lifecycle.ShutdownNotifier{shutdown},
		ShutdownTimeout: settings.Common.ShutdownTimeout, Backoff: backoff.CalculateDelay, Clock: systemClock,
	})
	os.Exit(cli.NewController(os.Stderr, cli.NewRunCommand(runner)).Run(ctx, os.Args[1:]))
}

func buildConnectors(settings config.IngestSettings, cache *redis.Connection, recorder metrics.IngestRecorder, logger *slog.Logger) ([]ingestion.Connector, []*source.DocumentConnector) {
	systemClock := clock.NewClock()
	sources, targets := settings.Sources, settings.Targets
	polling := source.PollingDependencies{
		Client: httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: sourceTimeout, WrapTransport: tracing.WrapHTTPTransport}),
		Clock:  systemClock, Drops: recorder, Failures: recorder, Logger: logger,
	}
	guarded := polling
	dialer := httpclient.NewGuardedDialer(httpclient.NewGuard(nil), net.DefaultResolver)
	guarded.Client = httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: sourceTimeout, DialContext: dialer.DialContext, WrapTransport: tracing.WrapHTTPTransport})
	seen := redis.NewFeedItemStore(cache)
	connectors := []ingestion.Connector{
		source.NewJetstreamConnector(source.JetstreamSettings{URLs: sources.JetstreamURLs, IdleTimeout: sources.JetstreamIdleTimeout}, systemClock, backoff, recorder, logger),
		source.NewHackerNewsConnector(source.HackerNewsSettings{BaseURL: sources.HackerNewsBaseURL, PollInterval: sources.HackerNewsPollInterval}, polling),
		source.NewGitHubConnector(source.GitHubSettings{BaseURL: sources.GitHubBaseURL, PollInterval: sources.GitHubPollInterval, Token: sources.GitHubToken}, polling),
		source.NewIssueConnector(source.IssueSettings{
			BaseURL: sources.GitHubBaseURL, PollInterval: sources.GitHubPollInterval, Token: sources.GitHubToken, Repositories: toIssueRepositories(targets.IssueRepositories),
		}, polling),
		source.NewHackerNewsThreadConnector(source.ThreadSettings{
			BaseURL: sources.HackerNewsBaseURL, PollInterval: sources.HackerNewsPollInterval, Selectors: toThreadSelectors(targets.ThreadSelectors),
		}, polling, seen),
		source.NewMastodonConnector(source.MastodonSettings{PollInterval: targets.MastodonPollInterval, Tags: toMastodonTags(targets.MastodonTags)}, guarded),
	}
	documents := buildDocumentConnectors(settings, polling, cache)
	for _, connector := range documents {
		connectors = append(connectors, connector)
	}
	return connectors, documents
}

func buildDocumentConnectors(settings config.IngestSettings, polling source.PollingDependencies, cache *redis.Connection) []*source.DocumentConnector {
	targets := settings.Targets
	documentSettings := source.DocumentSettings{
		PollInterval: targets.DocumentPollInterval, Concurrency: targets.DocumentConcurrency, Seeds: targets.Documents, URLTemplates: targets.DocumentURLTemplates,
	}
	feedSettings := documentSettings
	feedSettings.PollInterval = settings.Sources.FeedPollInterval
	seen, history := redis.NewFeedItemStore(cache), redis.NewDocumentHistoryStore(cache)
	connectors := []*source.DocumentConnector{}
	for _, connector := range source.NewDocumentConnectors(documentSettings, polling, seen, history) {
		if connector.Source() == domainsignal.SourceDocument {
			connectors = append(connectors, connector)
		}
	}
	for _, connector := range source.NewDocumentConnectors(feedSettings, polling, seen, history) {
		if connector.Source() == domainsignal.SourceFeed {
			connectors = append(connectors, connector)
		}
	}
	return connectors
}

func buildDiscovery(settings config.IngestSettings, wiring discoveryWiring, logger *slog.Logger) []lifecycle.Component {
	targets, systemClock := settings.Targets, clock.NewClock()
	catalog := discovery.NewTargetCatalog()
	lease := redis.NewLease(wiring.cache, probeLease, targets.ProbeInterval)
	router := source.NewDocumentRouter(wiring.documents, targets.Documents, catalog)
	prober := discovery.NewService(discovery.Settings{ProbeRate: targets.ProbeRate, MaximumActive: targets.MaximumActiveTargets}, discovery.Dependencies{
		Catalog: catalog, Publisher: kafka.NewTargetPublisher(wiring.producer, wiring.topics), Lease: lease,
		Prober: router, Clock: systemClock,
	})
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: wiring.clientTLS}
	reader := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: wiring.topics.Targets}, consumer.FollowTargets(catalog, wiring.skips))
	return []lifecycle.Component{
		schedule.NewTask("targets", reader.Run),
		schedule.NewTask("probe-lease", lease.ReleaseOnShutdown),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "route-targets", Interval: targets.DocumentPollInterval, Work: router.RouteTargets, Clock: systemClock, Logger: logger}),
		schedule.NewTickerJob(schedule.TickerSettings{Name: "probe-targets", Interval: targets.ProbeInterval, Work: prober.ProbeCandidates, Clock: systemClock, Logger: logger}),
	}
}

func toIssueRepositories(settings []config.IssueRepositorySetting) []source.IssueRepository {
	repositories := make([]source.IssueRepository, 0, len(settings))
	for _, setting := range settings {
		repositories = append(repositories, source.IssueRepository(setting))
	}
	return repositories
}

func toThreadSelectors(settings []config.ThreadSelectorSetting) []source.ThreadSelector {
	selectors := make([]source.ThreadSelector, 0, len(settings))
	for _, setting := range settings {
		selectors = append(selectors, source.ThreadSelector(setting))
	}
	return selectors
}

func toMastodonTags(settings []config.MastodonTagSetting) []source.MastodonTag {
	tags := make([]source.MastodonTag, 0, len(settings))
	for _, setting := range settings {
		tags = append(tags, source.MastodonTag(setting))
	}
	return tags
}

func buildProbe(common config.CommonSettings, files config.TLSSettings, metricsHandler http.Handler, shutdown *state.ShutdownState, resources []lifecycle.Resource) lifecycle.Component {
	probeTLS, err := mtls.BuildProbeServerConfig(mtls.TLSFiles(files), clock.NewClock())
	exitOnError(err, exitFailure)
	handler := probe.NewHandler(probe.ProbeDependencies{
		Metrics: metricsHandler, CheckTimeout: readinessTimeout, Profiling: common.ProbeProfiling,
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
