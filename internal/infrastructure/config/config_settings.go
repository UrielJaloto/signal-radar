package config

import (
	"bytes"
	"log/slog"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	loginRequestsPerMinute = 10
	loginBurst             = 10
	maximumBodyBytes       = 1 << 20
	maximumListItems       = 50
	maximumFeedURLs        = 200
	minimumClientSecret    = 32
	callbackPath           = "/auth/callback"
	sslModeParameter       = "sslmode"
	sslModeVerifyFull      = "verify-full"

	defaultMaximumBufferedRecords = 50_000
	defaultProducerLinger         = 10 * time.Millisecond
	defaultCompression            = "snappy"
	maximumBufferedRecords        = 1_000_000
	defaultProducerConnections    = 1
	maximumProducerConnections    = 16
)

var (
	topicPrefixPattern = regexp.MustCompile(`^([a-z0-9-]{0,32}\.)?$`)
	bucketPattern      = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	developerHosts     = []string{"localhost", "127.0.0.1", "::1", "host.docker.internal"}
	logLevels          = []string{"debug", "info", "warn", "error"}
)

type TracingSettings struct {
	Endpoint *url.URL
}

type CommonSettings struct {
	LogLevel         slog.Level
	Tracing          TracingSettings
	ShutdownTimeout  time.Duration
	ReadinessTimeout time.Duration
	Retry            RetrySettings
	ProbeAddress     string
	ProbeProfiling   bool
}

type RetrySettings struct {
	BaseDelay    time.Duration
	MaximumDelay time.Duration
}

type TLSSettings struct {
	CAFile          string
	CertificateFile string
	KeyFile         string
}

type DatabaseSettings struct {
	URL                string
	Password           string
	MaximumConnections int
	StatementTimeout   time.Duration
	ConnectionLifetime time.Duration
}

type KafkaSettings struct {
	Brokers                []string
	Username               string
	Password               string
	TopicPrefix            string
	MaximumBufferedRecords int
	ProducerLinger         time.Duration
	Compression            string
	ProducerConnections    int
}

type RedisSettings struct {
	URL            string
	Username       string
	Password       string
	DialTimeout    time.Duration
	CommandTimeout time.Duration
	PoolSize       int
}

func readCommonSettings(reader *Reader) CommonSettings {
	level := slog.LevelInfo
	if err := level.UnmarshalText([]byte(reader.ReadChoice("RADAR_LOG_LEVEL", "info", logLevels...))); err != nil {
		level = slog.LevelInfo
	}
	return CommonSettings{
		LogLevel:         level,
		Tracing:          TracingSettings{Endpoint: reader.ReadURL("RADAR_OTLP_ENDPOINT", "", "https")},
		ShutdownTimeout:  reader.ReadDuration("RADAR_SHUTDOWN_TIMEOUT", DurationRule{Fallback: 20 * time.Second, Minimum: time.Second, Maximum: 120 * time.Second}),
		ReadinessTimeout: reader.ReadDuration("RADAR_READINESS_TIMEOUT", DurationRule{Fallback: 2 * time.Second, Minimum: 100 * time.Millisecond, Maximum: 30 * time.Second}),
		Retry:            readRetrySettings(reader),
		ProbeAddress:     reader.ReadAddress("RADAR_PROBE_ADDR", ":9090"),
		ProbeProfiling:   reader.ReadChoice("RADAR_PROBE_PROFILING", "disabled", "disabled", "enabled") == "enabled",
	}
}

func readRetrySettings(reader *Reader) RetrySettings {
	retry := RetrySettings{
		BaseDelay:    reader.ReadDuration("RADAR_RETRY_BASE_DELAY", DurationRule{Fallback: time.Second, Minimum: 10 * time.Millisecond, Maximum: time.Minute}),
		MaximumDelay: reader.ReadDuration("RADAR_RETRY_MAXIMUM_DELAY", DurationRule{Fallback: 30 * time.Second, Minimum: time.Second, Maximum: 10 * time.Minute}),
	}
	if retry.BaseDelay > retry.MaximumDelay {
		reader.addProblem("RADAR_RETRY_BASE_DELAY", "above RADAR_RETRY_MAXIMUM_DELAY")
	}
	return retry
}

func readTLSSettings(reader *Reader) TLSSettings {
	return TLSSettings{
		CAFile:          reader.RequireString("RADAR_TLS_CA_FILE"),
		CertificateFile: reader.RequireString("RADAR_TLS_CERT_FILE"),
		KeyFile:         reader.RequireString("RADAR_TLS_KEY_FILE"),
	}
}

func readDatabaseSettings(reader *Reader, prefix string) DatabaseSettings {
	address := reader.RequireURL(prefix+"DATABASE_URL", "postgres")
	if address != nil && address.Query().Get(sslModeParameter) != sslModeVerifyFull {
		reader.addProblem(prefix+"DATABASE_URL", "sslmode must be verify-full")
	}
	return DatabaseSettings{
		URL:                formatURL(address),
		Password:           reader.ReadSecret(prefix + "DATABASE_PASSWORD"),
		MaximumConnections: reader.ReadInteger("RADAR_DATABASE_MAX_CONNECTIONS", IntegerRule{Fallback: 20, Minimum: 1, Maximum: 200}),
		StatementTimeout:   reader.ReadDuration("RADAR_DATABASE_STATEMENT_TIMEOUT", DurationRule{Fallback: 5 * time.Second, Minimum: time.Second, Maximum: time.Minute}),
		ConnectionLifetime: reader.ReadDuration("RADAR_DATABASE_CONNECTION_LIFETIME", DurationRule{Fallback: 30 * time.Minute, Minimum: time.Minute, Maximum: 24 * time.Hour}),
	}
}

func readKafkaSettings(reader *Reader) KafkaSettings {
	brokers := reader.ReadStringList("RADAR_KAFKA_BROKERS", "", maximumListItems)
	if len(brokers) == 0 {
		reader.addProblem("RADAR_KAFKA_BROKERS", reasonMissing)
	}
	for _, broker := range brokers {
		reader.validateAddress("RADAR_KAFKA_BROKERS", broker)
	}
	prefix := reader.ReadString("RADAR_TOPIC_PREFIX", "")
	if !topicPrefixPattern.MatchString(prefix) {
		reader.addProblem("RADAR_TOPIC_PREFIX", "must match [a-z0-9-]{0,32} followed by a dot")
	}
	return KafkaSettings{
		Brokers:     brokers,
		Username:    reader.RequireString("RADAR_KAFKA_USERNAME"),
		Password:    reader.ReadSecret("RADAR_KAFKA_PASSWORD"),
		TopicPrefix: prefix,
		MaximumBufferedRecords: reader.ReadInteger("RADAR_KAFKA_MAX_BUFFERED_RECORDS", IntegerRule{
			Fallback: defaultMaximumBufferedRecords, Minimum: 1, Maximum: maximumBufferedRecords,
		}),
		ProducerLinger: reader.ReadDuration("RADAR_KAFKA_PRODUCER_LINGER", DurationRule{Fallback: defaultProducerLinger, Minimum: 0, Maximum: time.Second}),
		Compression:    reader.ReadChoice("RADAR_KAFKA_COMPRESSION", defaultCompression, "none", "gzip", "snappy", "lz4", "zstd"),
		ProducerConnections: reader.ReadInteger("RADAR_KAFKA_PRODUCER_CONNECTIONS", IntegerRule{
			Fallback: defaultProducerConnections, Minimum: 1, Maximum: maximumProducerConnections,
		}),
	}
}

func readRedisSettings(reader *Reader) RedisSettings {
	return RedisSettings{
		URL:            formatURL(reader.RequireURL("RADAR_REDIS_URL", "rediss")),
		Username:       reader.RequireString("RADAR_REDIS_USERNAME"),
		Password:       reader.ReadSecret("RADAR_REDIS_PASSWORD"),
		DialTimeout:    reader.ReadDuration("RADAR_REDIS_DIAL_TIMEOUT", DurationRule{Fallback: 2 * time.Second, Minimum: 100 * time.Millisecond, Maximum: 30 * time.Second}),
		CommandTimeout: reader.ReadDuration("RADAR_REDIS_COMMAND_TIMEOUT", DurationRule{Fallback: 500 * time.Millisecond, Minimum: 50 * time.Millisecond, Maximum: 10 * time.Second}),
		PoolSize:       reader.ReadInteger("RADAR_REDIS_POOL_SIZE", IntegerRule{Fallback: 50, Minimum: 1, Maximum: 1000}),
	}
}

func readGRPCAddress(reader *Reader) string {
	return reader.ReadAddress("RADAR_GRPC_ADDR", ":9000")
}

func validateDistinctKeys(reader *Reader, names []string, keys [][]byte) {
	for index, key := range keys {
		isRepeated := slices.ContainsFunc(keys[:index], func(earlier []byte) bool { return earlier != nil && bytes.Equal(earlier, key) })
		if isRepeated {
			reader.addProblem(names[index], "keys must differ")
		}
	}
}

func isDeveloperHost(address *url.URL) bool {
	return slices.ContainsFunc(developerHosts, func(host string) bool { return strings.EqualFold(address.Hostname(), host) })
}

func formatHost(address *url.URL) string {
	if address == nil {
		return ""
	}
	return address.Host
}

func formatURL(address *url.URL) string {
	if address == nil {
		return ""
	}
	return address.String()
}

func (t TracingSettings) FormatEndpoint() string {
	if t.Endpoint == nil {
		return ""
	}
	return t.Endpoint.String()
}
