package config

import (
	"net/netip"
	"time"
)

type GRPCClientSettings struct {
	QueryTarget    string
	TrendTarget    string
	DeliveryTarget string
	CallTimeout    time.Duration
	Keepalive      time.Duration
}

type OIDCSettings struct {
	IssuerURL    string
	ClientID     string
	ClientSecret string
	RedirectURL  string
}

type KeySettings struct {
	SessionKey         []byte
	SecretStorageKey   []byte
	SecretTransportKey []byte
}

type LimitSettings struct {
	RequestsPerSecond      float64
	LoginRequestsPerSecond float64
	Burst                  int
	LoginBurst             int
	MaximumBodyBytes       int
}

type LiveSettings struct {
	MaximumPerTenant    int
	ReauthorizeInterval time.Duration
	PingInterval        time.Duration
	WriteTimeout        time.Duration
}

type HTTPSettings struct {
	Address                  string
	PublicURL                string
	PublicHost               string
	TrustedProxyCIDRs        []netip.Prefix
	RequestTimeout           time.Duration
	Limits                   LimitSettings
	Live                     LiveSettings
	IdempotencyPurgeInterval time.Duration
	SessionLifetime          time.Duration
}

type APISettings struct {
	Common     CommonSettings
	TLS        TLSSettings
	Database   DatabaseSettings
	Kafka      KafkaSettings
	Redis      RedisSettings
	GRPCClient GRPCClientSettings
	OIDC       OIDCSettings
	Keys       KeySettings
	HTTP       HTTPSettings
}

func LoadAPISettings(reader *Reader) (APISettings, error) {
	http := readHTTPSettings(reader)
	settings := APISettings{
		Common:     readCommonSettings(reader),
		TLS:        readTLSSettings(reader),
		Database:   readDatabaseSettings(reader, "RADAR_"),
		Kafka:      readKafkaSettings(reader),
		Redis:      readRedisSettings(reader),
		GRPCClient: readGRPCClientSettings(reader),
		OIDC:       readOIDCSettings(reader, http.PublicURL),
		Keys:       readKeySettings(reader),
		HTTP:       http,
	}
	return settings, reader.ValidateValues()
}

func readGRPCClientSettings(reader *Reader) GRPCClientSettings {
	return GRPCClientSettings{
		QueryTarget:    reader.RequireAddress("RADAR_QUERY_GRPC_TARGET"),
		TrendTarget:    reader.RequireAddress("RADAR_TREND_GRPC_TARGET"),
		DeliveryTarget: reader.RequireAddress("RADAR_DELIVERY_GRPC_TARGET"),
		CallTimeout:    reader.ReadDuration("RADAR_GRPC_CALL_TIMEOUT", DurationRule{Fallback: 2 * time.Second, Minimum: 100 * time.Millisecond, Maximum: 30 * time.Second}),
		Keepalive:      reader.ReadDuration("RADAR_GRPC_KEEPALIVE", DurationRule{Fallback: 30 * time.Second, Minimum: 10 * time.Second, Maximum: 10 * time.Minute}),
	}
}

func readOIDCSettings(reader *Reader, publicURL string) OIDCSettings {
	secret := reader.ReadSecret("RADAR_OIDC_CLIENT_SECRET")
	if secret != "" && len(secret) < minimumClientSecret {
		reader.addProblem("RADAR_OIDC_CLIENT_SECRET", "at least 32 characters")
	}
	redirect := ""
	if publicURL != "" {
		redirect = publicURL + callbackPath
	}
	return OIDCSettings{
		IssuerURL:    formatURL(reader.RequireURL("RADAR_OIDC_ISSUER_URL", "https")),
		ClientID:     reader.ReadString("RADAR_OIDC_CLIENT_ID", "radar-dashboard"),
		ClientSecret: secret,
		RedirectURL:  redirect,
	}
}

func readKeySettings(reader *Reader) KeySettings {
	names := []string{"RADAR_SESSION_KEY", "RADAR_SECRET_STORAGE_KEY", "RADAR_SECRET_TRANSPORT_KEY"}
	keys := [][]byte{reader.ReadKey(names[0]), reader.ReadKey(names[1]), reader.ReadKey(names[2])}
	validateDistinctKeys(reader, names, keys)
	return KeySettings{SessionKey: keys[0], SecretStorageKey: keys[1], SecretTransportKey: keys[2]}
}

func readHTTPSettings(reader *Reader) HTTPSettings {
	publicURL := reader.RequireURL("RADAR_PUBLIC_URL", "http", "https")
	return HTTPSettings{
		Address:           reader.ReadAddress("RADAR_HTTP_ADDR", ":8080"),
		PublicURL:         formatURL(publicURL),
		PublicHost:        formatHost(publicURL),
		TrustedProxyCIDRs: reader.ReadPrefixList("RADAR_TRUSTED_PROXY_CIDRS", maximumListItems),
		RequestTimeout:    reader.ReadDuration("RADAR_REQUEST_TIMEOUT", DurationRule{Fallback: 10 * time.Second, Minimum: time.Second, Maximum: time.Minute}),
		Limits:            readLimitSettings(reader),
		Live: LiveSettings{
			MaximumPerTenant:    reader.ReadInteger("RADAR_MAX_WEBSOCKETS_PER_TENANT", IntegerRule{Fallback: 20, Minimum: 1, Maximum: 1000}),
			ReauthorizeInterval: reader.ReadDuration("RADAR_LIVE_REAUTHORIZE_INTERVAL", DurationRule{Fallback: time.Minute, Minimum: 10 * time.Second, Maximum: 10 * time.Minute}),
			PingInterval:        reader.ReadDuration("RADAR_LIVE_PING_INTERVAL", DurationRule{Fallback: 30 * time.Second, Minimum: time.Second, Maximum: 10 * time.Minute}),
			WriteTimeout:        reader.ReadDuration("RADAR_LIVE_WRITE_TIMEOUT", DurationRule{Fallback: 10 * time.Second, Minimum: time.Second, Maximum: time.Minute}),
		},
		IdempotencyPurgeInterval: reader.ReadDuration("RADAR_IDEMPOTENCY_PURGE_INTERVAL", DurationRule{Fallback: 10 * time.Minute, Minimum: time.Minute, Maximum: 24 * time.Hour}),
		SessionLifetime:          reader.ReadDuration("RADAR_SESSION_LIFETIME", DurationRule{Fallback: 8 * time.Hour, Minimum: 15 * time.Minute, Maximum: 30 * 24 * time.Hour}),
	}
}

func readLimitSettings(reader *Reader) LimitSettings {
	rate := reader.ReadInteger("RADAR_RATE_LIMIT_RPS", IntegerRule{Fallback: 20, Minimum: 1, Maximum: 10000})
	burst := reader.ReadInteger("RADAR_RATE_LIMIT_BURST", IntegerRule{Fallback: 40, Minimum: 1, Maximum: 10000})
	if burst < rate {
		reader.addProblem("RADAR_RATE_LIMIT_BURST", "must be at least RADAR_RATE_LIMIT_RPS")
	}
	return LimitSettings{
		RequestsPerSecond:      float64(rate),
		LoginRequestsPerSecond: float64(loginRequestsPerMinute) / float64(time.Minute/time.Second),
		Burst:                  burst,
		LoginBurst:             loginBurst,
		MaximumBodyBytes:       maximumBodyBytes,
	}
}
