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

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/grpcclient"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/identifier"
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
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/probe"
	"github.com/UrielJaloto/signal-radar/internal/presentation/rest"
	"github.com/UrielJaloto/signal-radar/internal/presentation/web"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
	"google.golang.org/grpc"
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
		Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, ProducerConnections: settings.Kafka.ProducerConnections, TLS: clientTLS,
	}, kafka.NewTopicNames(settings.Kafka.TopicPrefix), tracing.NewPropagator())
	exitOnError(err, exitFailure)
	connection, err := kafka.NewConnection(kafka.ConnectionSettings{
		Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, ProducerConnections: settings.Kafka.ProducerConnections, TLS: clientTLS,
	})
	exitOnError(err, exitFailure)
	wired := buildServices(settings, database, cache, provider, publisher)
	wired.targetCatalog = discovery.NewTargetCatalog()
	wired.targets = discovery.NewRegistry(wired.targetCatalog, kafka.NewTargetPublisher(kafka.NewProducer(connection, tracing.NewPropagator()), kafka.NewTopicNames(settings.Kafka.TopicPrefix)), systemClock)
	runner := lifecycle.NewService(lifecycle.RunDependencies{
		Resources: []lifecycle.Resource{schedule.NewCloser("tracing", stopTracing), database, cache, provider, schedule.NewCloser("outbox-publisher", publisher.Close), connection},
		Components: append(buildConsumers(settings, clientTLS, wired, metrics.NewConsumerRecorder(registry), logger),
			buildHTTPServer(settings, wired, cache, metrics.NewHTTPRecorder(registry), logger),
			schedule.NewRestartingJob(schedule.RestartSettings{Name: "outbox", Work: wired.outbox.RelayEvents, Backoff: backoff, Clock: systemClock, Logger: logger}),
			schedule.NewTickerJob(schedule.TickerSettings{Name: "purge-idempotency", Interval: settings.HTTP.IdempotencyPurgeInterval, Work: wired.idempotency.PurgeExpired, Clock: systemClock, Logger: logger}),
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
	handler := probe.NewHandler(probe.ProbeDependencies{
		Metrics: metricsHandler, CheckTimeout: readinessTimeout, Profiling: common.ProbeProfiling,
		Checks: probe.BuildReadinessChecks(shutdown.CheckNotDraining, resources),
	})
	server := httpserver.NewHTTPServer(common.ProbeAddress, handler, httpserver.BuildDefaultHTTPServerSettings())
	return httpserver.NewHTTPComponent(httpserver.HTTPComponentSettings{Name: "probe", Server: server, TLS: probeTLS, ShutdownTimeout: common.ShutdownTimeout})
}

func buildCipher(key []byte, purpose string) secret.Cipher {
	cipher, err := secret.NewCipher(key, purpose, crand.Reader)
	exitOnError(err, exitFailure)
	return cipher
}

func exitOnError(err error, code int) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}

type services struct {
	members        *membership.Service
	keys           *access.Service
	watches        *catalog.Service
	rules          *rulebook.Service
	insight        *insight.Service
	idempotency    *idempotency.Service
	live           *live.Service
	signIn         *signin.Service
	outbox         *outbox.Service
	authentication *authentication.Service
	targetCatalog  *discovery.TargetCatalog
	targets        *discovery.Registry
}

func buildServices(settings config.APISettings, database *postgres.Database, cache *redis.Connection, provider *oidc.Provider, publisher *kafka.EventPublisher) services {
	systemClock, transaction := clock.NewClock(), postgres.NewTransactionRunner(database)
	stamper, issuer, audits := identifier.NewStamper(systemClock, crand.Reader), secret.NewIssuer(crand.Reader), postgres.NewAuditRepository(database)
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	outboxTopics := postgres.OutboxTopics{Watches: topics.Watches, AlertRules: topics.AlertRules}
	writer := postgres.NewOutboxWriter(database, buildCipher(settings.Keys.SecretTransportKey, secret.PurposeRuleSecretTransport), outboxTopics)
	members := membership.NewService(postgres.NewTenantRepository(database), postgres.NewMemberRepository(database), audits, transaction, stamper)
	keys := access.NewService(postgres.NewAPIKeyRepository(database), audits, issuer, transaction, stamper)
	watchRepository := postgres.NewWatchRepository(database)
	ruleRepository := postgres.NewRuleRepository(database, buildCipher(settings.Keys.SecretStorageKey, secret.PurposeRuleSecretStorage), writer)
	watches := catalog.NewService(watchRepository, audits, transaction, stamper, writer)
	rules := rulebook.NewService(ruleRepository, audits, transaction, stamper, issuer)
	sealer := secret.NewSealer(buildCipher(settings.Keys.SessionKey, secret.PurposeLogin), buildCipher(settings.Keys.SessionKey, secret.PurposeSession))
	signIn := signin.NewService(provider, sealer, issuer, systemClock, redis.NewSessionRevoker(cache), settings.HTTP.SessionLifetime)
	return services{
		members: members, keys: keys, watches: watches, rules: rules, signIn: signIn,
		insight:        buildInsight(settings, watchRepository, ruleRepository),
		idempotency:    idempotency.NewService(postgres.NewIdempotencyRepository(database), transaction, systemClock),
		live:           live.NewService(state.NewSubscriptionHub(), watchRepository, settings.HTTP.Live.MaximumPerTenant),
		outbox:         outbox.NewService(postgres.NewOutboxStore(database, outboxTopics), publisher),
		authentication: authentication.NewService(signIn, members, keys),
	}
}

func buildInsight(settings config.APISettings, watches postgres.WatchRepository, rules postgres.RuleRepository) *insight.Service {
	clientSettings := grpcclient.ClientSettings{CallTimeout: settings.GRPCClient.CallTimeout, Keepalive: settings.GRPCClient.Keepalive}
	return insight.NewService(
		grpcclient.NewQueryClient(dialService(settings, settings.GRPCClient.QueryTarget), clientSettings),
		grpcclient.NewTrendClient(dialService(settings, settings.GRPCClient.TrendTarget), clientSettings),
		grpcclient.NewDeliveryClient(dialService(settings, settings.GRPCClient.DeliveryTarget), clientSettings),
		watches, rules,
	)
}

func dialService(settings config.APISettings, target string) *grpc.ClientConn {
	connection, err := grpcclient.DialMutual(grpcclient.MutualDialSettings{
		Target: target, TLSFiles: mtls.TLSFiles(settings.TLS), Clock: clock.NewClock(),
		Client: grpcclient.ClientSettings{CallTimeout: settings.GRPCClient.CallTimeout, Keepalive: settings.GRPCClient.Keepalive},
	}, tracing.BuildGRPCDialOption())
	exitOnError(err, exitFailure)
	return connection
}

func buildConsumers(settings config.APISettings, clientTLS *tls.Config, wired services, recorder metrics.ConsumerRecorder, logger *slog.Logger) []lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS}
	tail := consumer.NewTailReader(consumer.TailSettings{Client: client, Topic: topics.Enriched}, wired.live, recorder)
	failures := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable), Topic: topics.RuleFailures, Backoff: backoff.CalculateDelay},
		consumer.NewRuleFailureHandler(wired.rules, recorder), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Batches: recorder, Logger: logger}, clock.NewClock())
	targets := consumer.NewStateReader(consumer.StateSettings{Client: client, Topic: topics.Targets}, consumer.FollowTargets(wired.targetCatalog, recorder))
	return []lifecycle.Component{schedule.NewTask("live", tail.Run), schedule.NewTask("rule-failures", failures.Run), schedule.NewTask("targets", targets.Run)}
}

func buildHTTPServer(settings config.APISettings, wired services, cache *redis.Connection, recorder metrics.HTTPRecorder, logger *slog.Logger) lifecycle.Component {
	systemClock, stamper, limits := clock.NewClock(), identifier.NewStamper(clock.NewClock(), crand.Reader), settings.HTTP.Limits
	assets := web.NewStaticFiles()
	pages := web.NewPages(web.PageDependencies{
		Sessions: wired.authentication, Watches: wired.watches, Signals: wired.insight, Rules: wired.rules, Keys: wired.keys, Members: wired.members, Targets: wired.targets, IDs: stamper, Assets: assets,
	})
	liveHandler := web.NewLiveHandler(web.LiveDependencies{
		Authenticator: wired.authentication, Subscriber: wired.live, Tickers: systemClock, IDs: stamper,
		Settings: web.LiveSettings{PublicHost: settings.HTTP.PublicHost, ReauthorizeInterval: settings.HTTP.Live.ReauthorizeInterval, PingInterval: livePingInterval, WriteTimeout: liveWriteTimeout},
	})
	router := rest.NewRouter(rest.RouterDependencies{
		Guards: rest.GuardDependencies{
			Authenticator: wired.authentication, KeyUses: wired.keys, Idempotency: wired.idempotency,
			Limiter:      redis.NewLimiter(cache, redis.LimitPolicy{Rate: limits.RequestsPerSecond, Burst: limits.Burst}, systemClock),
			LoginLimiter: redis.NewLimiter(cache, redis.LimitPolicy{Rate: limits.LoginRequestsPerSecond, Burst: limits.LoginBurst}, systemClock),
		},
		Handlers: rest.HandlerSet{
			Watches: rest.NewWatchHandler(wired.watches), Signals: rest.NewSignalHandler(wired.insight), Rules: rest.NewRuleHandler(wired.rules),
			Keys: rest.NewKeyHandler(wired.keys), Members: rest.NewMemberHandler(wired.members), Audit: rest.NewAuditHandler(wired.keys),
			Exports: rest.NewExportHandler(wired.insight), Targets: rest.NewTargetHandler(wired.targets),
		},
		Live: liveHandler, Site: web.NewSite(pages, web.NewLoginHandler(wired.signIn, wired.authentication, stamper, settings.HTTP.SessionLifetime), assets),
		Logger: logger, Clock: systemClock, WrapRoute: recorder.WrapRoute,
		Settings: rest.RouterSettings{RequestTimeout: settings.HTTP.RequestTimeout, TrustedProxies: settings.HTTP.TrustedProxyCIDRs},
	})
	server := httpserver.NewHTTPServer(settings.HTTP.Address, tracing.WrapHTTPHandler(executable, router), httpserver.BuildDefaultHTTPServerSettings())
	return httpserver.NewHTTPComponent(httpserver.HTTPComponentSettings{Name: "http", Server: server, ShutdownTimeout: settings.Common.ShutdownTimeout})
}
