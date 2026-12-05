package main

import (
	"context"
	crand "crypto/rand"
	"crypto/tls"
	"log/slog"
	"net"
	"net/url"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/grpcclient"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpserver"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/identifier"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/metrics"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/oidc"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/postgres"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/redis"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/schedule"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/state"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
	"github.com/UrielJaloto/signal-radar/internal/presentation/consumer"
	"github.com/UrielJaloto/signal-radar/internal/presentation/rest"
	"github.com/UrielJaloto/signal-radar/internal/presentation/web"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/lifecycle"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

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
	serverName, _, _ := net.SplitHostPort(target)
	clientTLS, err := mtls.BuildMutualClientConfig(mtls.TLSFiles(settings.TLS), serverName, clock.NewClock())
	exitOnError(err, exitFailure)
	connection, err := grpc.NewClient(target, grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)), tracing.BuildGRPCDialOption())
	exitOnError(err, exitFailure)
	return connection
}

func buildConsumers(settings config.APISettings, clientTLS *tls.Config, wired services, recorder metrics.ConsumerRecorder, logger *slog.Logger) []lifecycle.Component {
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	client := consumer.ClientSettings{Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, TLS: clientTLS}
	tail := consumer.NewTailReader(consumer.TailSettings{Client: client, Topic: topics.Enriched}, wired.live, recorder)
	failures := consumer.NewGroupReader(consumer.GroupSettings{Client: client, Group: topics.PrefixName(executable), Topic: topics.RuleFailures, Backoff: backoff.CalculateDelay},
		consumer.NewRuleFailureHandler(wired.rules, recorder), consumer.ReaderObservers{Tracer: tracing.NewPropagator(), Lag: recorder, Skips: recorder, Logger: logger}, clock.NewClock())
	return []lifecycle.Component{schedule.NewTask("live", tail.Run), schedule.NewTask("rule-failures", failures.Run)}
}

func buildHTTPServer(settings config.APISettings, wired services, cache *redis.Connection, recorder metrics.HTTPRecorder, logger *slog.Logger) lifecycle.Component {
	systemClock, stamper, limits := clock.NewClock(), identifier.NewStamper(clock.NewClock(), crand.Reader), settings.HTTP.Limits
	assets := web.NewStaticFiles()
	pages := web.NewPages(web.PageDependencies{
		Sessions: wired.authentication, Watches: wired.watches, Signals: wired.insight, Rules: wired.rules, Keys: wired.keys, Members: wired.members, IDs: stamper, Assets: assets,
	})
	liveHandler := web.NewLiveHandler(web.LiveDependencies{
		Authenticator: wired.authentication, Subscriber: wired.live, Tickers: systemClock, IDs: stamper,
		Settings: web.LiveSettings{PublicHost: readHost(settings.HTTP.PublicURL), ReauthorizeInterval: settings.HTTP.Live.ReauthorizeInterval, PingInterval: livePingInterval, WriteTimeout: liveWriteTimeout},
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
		},
		Live: liveHandler, Site: web.NewSite(pages, web.NewLoginHandler(wired.signIn, wired.authentication, stamper, settings.HTTP.SessionLifetime), assets),
		Logger: logger, Clock: systemClock, WrapRoute: recorder.WrapRoute,
		Settings: rest.RouterSettings{RequestTimeout: settings.HTTP.RequestTimeout, TrustedProxies: settings.HTTP.TrustedProxyCIDRs},
	})
	server := httpserver.NewHTTPServer(settings.HTTP.Address, tracing.WrapHTTPHandler(executable, router), httpserver.BuildDefaultHTTPServerSettings())
	return schedule.NewTask("http", func(ctx context.Context) error {
		return httpserver.RunHTTP(ctx, server, settings.Common.ShutdownTimeout)
	})
}

func readHost(address string) string {
	parsed, _ := url.Parse(address)
	return parsed.Host
}
