package config

import (
	"errors"
	"log/slog"
	"maps"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

const (
	sessionKey   = "0000000000000000000000000000000000000000000000000000000000000001"
	storageKey   = "0000000000000000000000000000000000000000000000000000000000000002"
	transportKey = "0000000000000000000000000000000000000000000000000000000000000003"
)

var commonVariables = map[string]string{
	"RADAR_TLS_CA_FILE":    "/tls/ca.pem",
	"RADAR_TLS_CERT_FILE":  "/tls/tls.crt",
	"RADAR_TLS_KEY_FILE":   "/tls/tls.key",
	"RADAR_KAFKA_BROKERS":  "kafka:9093",
	"RADAR_KAFKA_USERNAME": "radar_api",
	"RADAR_KAFKA_PASSWORD": "kafka-password",
}

var databaseVariables = map[string]string{
	"RADAR_DATABASE_URL":      "postgres://radar_api@postgres:5432/radar?sslmode=verify-full",
	"RADAR_DATABASE_PASSWORD": "database-password",
}

var redisVariables = map[string]string{
	"RADAR_REDIS_URL":      "rediss://redis:6379",
	"RADAR_REDIS_USERNAME": "radar_api",
	"RADAR_REDIS_PASSWORD": "redis-password",
}

var apiVariables = map[string]string{
	"RADAR_QUERY_GRPC_TARGET":    "index:9000",
	"RADAR_TREND_GRPC_TARGET":    "match:9000",
	"RADAR_DELIVERY_GRPC_TARGET": "alert:9000",
	"RADAR_OIDC_ISSUER_URL":      "https://kubernetes.docker.internal:18443/realms/radar",
	"RADAR_OIDC_CLIENT_SECRET":   strings.Repeat("x", 32),
	"RADAR_PUBLIC_URL":           "http://localhost:8080",
	"RADAR_SESSION_KEY":          sessionKey,
	"RADAR_SECRET_STORAGE_KEY":   storageKey,
	"RADAR_SECRET_TRANSPORT_KEY": transportKey,
}

func buildLookup(groups ...map[string]string) func(string) (string, bool) {
	variables := map[string]string{}
	for _, group := range groups {
		maps.Copy(variables, group)
	}
	return func(name string) (string, bool) {
		value, isSet := variables[name]
		return value, isSet
	}
}

func withVariables(base map[string]string, overrides map[string]string) map[string]string {
	merged := maps.Clone(base)
	maps.Copy(merged, overrides)
	return merged
}

func readProblems(t *testing.T, err error) []string {
	t.Helper()
	var invalid *InvalidConfigurationError
	if !errors.As(err, &invalid) {
		t.Fatalf("error = %v, want *InvalidConfigurationError", err)
	}
	return invalid.Problems
}

func requireProblem(t *testing.T, err error, problem string) {
	t.Helper()
	problems := readProblems(t, err)
	if !slices.Contains(problems, problem) {
		t.Fatalf("problems = %v, want %q", problems, problem)
	}
}

func loadAPI(overrides map[string]string) (APISettings, error) {
	return LoadAPISettings(NewReader(buildLookup(commonVariables, databaseVariables, redisVariables, apiVariables, overrides)))
}

func TestLoadAPISettings_Defaults(t *testing.T) {
	settings, err := loadAPI(nil)
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if settings.Common.LogLevel != slog.LevelInfo || settings.Common.ShutdownTimeout != 20*time.Second || settings.Common.ProbeAddress != ":9090" || settings.Common.ProbeProfiling || settings.Common.Tracing.Endpoint != nil {
		t.Fatalf("common = %+v", settings.Common)
	}
	if settings.HTTP.Address != ":8080" || settings.HTTP.RequestTimeout != 10*time.Second || settings.HTTP.Limits.RequestsPerSecond != 20 || settings.HTTP.Limits.Burst != 40 {
		t.Fatalf("http = %+v", settings.HTTP)
	}
	if settings.HTTP.PublicHost != "localhost:8080" || settings.HTTP.Live.MaximumPerTenant != 20 || settings.HTTP.Live.ReauthorizeInterval != time.Minute || settings.Database.MaximumConnections != 20 {
		t.Fatalf("live = %+v, database = %+v", settings.HTTP.Live, settings.Database)
	}
	if settings.OIDC.ClientID != "radar-dashboard" || settings.OIDC.RedirectURL != "http://localhost:8080/auth/callback" || len(settings.Keys.SessionKey) != 32 {
		t.Fatalf("oidc = %+v", settings.OIDC)
	}
}

func TestLoadAPISettings_OperatorDefaults(t *testing.T) {
	settings, err := loadAPI(nil)
	redis, grpc := settings.Redis, settings.GRPCClient
	if err != nil || redis.DialTimeout != 2*time.Second || redis.CommandTimeout != 500*time.Millisecond || redis.PoolSize != 50 {
		t.Fatalf("redis = %+v, error = %v", redis, err)
	}
	if grpc.CallTimeout != 2*time.Second || grpc.Keepalive != 30*time.Second || settings.HTTP.IdempotencyPurgeInterval != 10*time.Minute || settings.HTTP.SessionLifetime != 8*time.Hour {
		t.Fatalf("grpc = %+v, purge = %v", grpc, settings.HTTP.IdempotencyPurgeInterval)
	}
}

func TestLoadAPISettings_MissingRequired(t *testing.T) {
	_, err := LoadAPISettings(NewReader(buildLookup()))
	problems := readProblems(t, err)
	required := []string{
		"RADAR_DATABASE_PASSWORD", "RADAR_DATABASE_URL", "RADAR_DELIVERY_GRPC_TARGET", "RADAR_KAFKA_BROKERS", "RADAR_KAFKA_PASSWORD",
		"RADAR_KAFKA_USERNAME", "RADAR_OIDC_CLIENT_SECRET", "RADAR_OIDC_ISSUER_URL", "RADAR_PUBLIC_URL", "RADAR_QUERY_GRPC_TARGET",
		"RADAR_REDIS_PASSWORD", "RADAR_REDIS_URL", "RADAR_REDIS_USERNAME", "RADAR_SECRET_STORAGE_KEY", "RADAR_SECRET_TRANSPORT_KEY",
		"RADAR_SESSION_KEY", "RADAR_TLS_CA_FILE", "RADAR_TLS_CERT_FILE", "RADAR_TLS_KEY_FILE", "RADAR_TREND_GRPC_TARGET",
	}
	want := make([]string, 0, len(required))
	for _, name := range required {
		want = append(want, name+": required")
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems = %v\nwant %v", problems, want)
	}
}

func TestReader_ReadDuration_Cases(t *testing.T) {
	rule := DurationRule{Fallback: 20 * time.Second, Minimum: time.Second, Maximum: 120 * time.Second}
	cases := []struct {
		name     string
		value    map[string]string
		duration time.Duration
		problem  string
	}{
		{name: "valid", value: map[string]string{"RADAR_X": "20s"}, duration: 20 * time.Second},
		{name: "below minimum", value: map[string]string{"RADAR_X": "0s"}, problem: "RADAR_X: out of range 1s..120s"},
		{name: "not a duration", value: map[string]string{"RADAR_X": "abc"}, duration: 20 * time.Second, problem: "RADAR_X: not a duration"},
		{name: "unset", duration: 20 * time.Second},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			reader := NewReader(buildLookup(testCase.value))
			duration := reader.ReadDuration("RADAR_X", rule)
			if duration != testCase.duration || !matchesProblem(reader.ValidateValues(), testCase.problem) {
				t.Fatalf("duration = %v, error = %v", duration, reader.ValidateValues())
			}
		})
	}
}

func matchesProblem(err error, problem string) bool {
	if problem == "" {
		return err == nil
	}
	var invalid *InvalidConfigurationError
	return errors.As(err, &invalid) && slices.Equal(invalid.Problems, []string{problem})
}

func TestReader_ReadInteger_Cases(t *testing.T) {
	rule := IntegerRule{Fallback: 20, Minimum: 1, Maximum: 200}
	cases := []struct {
		value   string
		number  int
		problem string
	}{
		{value: "50", number: 50},
		{value: "201", number: 201, problem: "RADAR_X: out of range 1..200"},
		{value: "many", number: 20, problem: "RADAR_X: not a number"},
	}
	for _, testCase := range cases {
		t.Run(testCase.value, func(t *testing.T) {
			reader := NewReader(buildLookup(map[string]string{"RADAR_X": testCase.value}))
			number := reader.ReadInteger("RADAR_X", rule)
			if number != testCase.number || !matchesProblem(reader.ValidateValues(), testCase.problem) {
				t.Fatalf("number = %d, error = %v", number, reader.ValidateValues())
			}
		})
	}
}

func TestReader_ReadURL_Cases(t *testing.T) {
	cases := []struct {
		value   string
		isURL   bool
		problem string
	}{
		{value: "https://x", isURL: true},
		{value: "ftp://x", isURL: true, problem: "RADAR_X: scheme must be one of http, https"},
		{value: "::", problem: "RADAR_X: not a URL"},
	}
	for _, testCase := range cases {
		t.Run(testCase.value, func(t *testing.T) {
			reader := NewReader(buildLookup(map[string]string{"RADAR_X": testCase.value}))
			address := reader.ReadURL("RADAR_X", "", "http", "https")
			if (address != nil) != testCase.isURL || !matchesProblem(reader.ValidateValues(), testCase.problem) {
				t.Fatalf("url = %v, error = %v", address, reader.ValidateValues())
			}
		})
	}
}

func TestReader_ReadURL_UnsetWithoutFallback(t *testing.T) {
	reader := NewReader(buildLookup())
	if address := reader.ReadURL("RADAR_X", "", "https"); address != nil || reader.ValidateValues() != nil {
		t.Fatalf("url = %v, error = %v", address, reader.ValidateValues())
	}
}

func TestReader_ReadChoice_Unknown(t *testing.T) {
	reader := NewReader(buildLookup(map[string]string{"RADAR_LOG_LEVEL": "loud"}))
	reader.ReadChoice("RADAR_LOG_LEVEL", "info", logLevels...)
	if !matchesProblem(reader.ValidateValues(), "RADAR_LOG_LEVEL: must be one of debug, info, warn, error") {
		t.Fatalf("error = %v", reader.ValidateValues())
	}
}

func TestReader_ReadAddress_Invalid(t *testing.T) {
	reader := NewReader(buildLookup(map[string]string{"RADAR_HTTP_ADDR": "8080"}))
	reader.ReadAddress("RADAR_HTTP_ADDR", ":8080")
	if !matchesProblem(reader.ValidateValues(), "RADAR_HTTP_ADDR: not a host:port address") {
		t.Fatalf("error = %v", reader.ValidateValues())
	}
}

func TestReader_ReadPrefixList_Invalid(t *testing.T) {
	reader := NewReader(buildLookup(map[string]string{"RADAR_X": "10.0.0.0/8, nope"}))
	prefixes := reader.ReadPrefixList("RADAR_X", maximumListItems)
	if len(prefixes) != 1 || !matchesProblem(reader.ValidateValues(), "RADAR_X: not a list of CIDRs") {
		t.Fatalf("prefixes = %v, error = %v", prefixes, reader.ValidateValues())
	}
}

func TestLoadAPISettings_BurstBelowRate(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_RATE_LIMIT_RPS": "50", "RADAR_RATE_LIMIT_BURST": "10"})
	requireProblem(t, err, "RADAR_RATE_LIMIT_BURST: must be at least RADAR_RATE_LIMIT_RPS")
}

func TestLoadAPISettings_SessionLifetime(t *testing.T) {
	settings, err := loadAPI(map[string]string{"RADAR_SESSION_LIFETIME": "720h"})
	if err != nil || settings.HTTP.SessionLifetime != 720*time.Hour {
		t.Fatalf("lifetime = %v, error = %v", settings.HTTP.SessionLifetime, err)
	}
	_, err = loadAPI(map[string]string{"RADAR_SESSION_LIFETIME": "721h"})
	requireProblem(t, err, "RADAR_SESSION_LIFETIME: out of range 900s..2592000s")
}

func TestLoadAPISettings_IssuerScheme(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_OIDC_ISSUER_URL": "http://keycloak:8080/realms/radar"})
	requireProblem(t, err, "RADAR_OIDC_ISSUER_URL: scheme must be one of https")
	if _, err := loadAPI(nil); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestLoadAPISettings_ShortClientSecret(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_OIDC_CLIENT_SECRET": "short"})
	requireProblem(t, err, "RADAR_OIDC_CLIENT_SECRET: at least 32 characters")
}

func TestLoadAPISettings_DatabaseSSLMode(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_DATABASE_URL": "postgres://radar_api@postgres:5432/radar"})
	requireProblem(t, err, "RADAR_DATABASE_URL: sslmode must be verify-full")
}

func TestLoadAPISettings_TopicPrefix(t *testing.T) {
	if _, err := loadAPI(map[string]string{"RADAR_TOPIC_PREFIX": "staging."}); err != nil {
		t.Fatalf("error = %v", err)
	}
	_, err := loadAPI(map[string]string{"RADAR_TOPIC_PREFIX": "Staging"})
	requireProblem(t, err, "RADAR_TOPIC_PREFIX: must match [a-z0-9-]{0,32} followed by a dot")
}

func TestLoadAPISettings_InvalidBroker(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_KAFKA_BROKERS": "kafka"})
	requireProblem(t, err, "RADAR_KAFKA_BROKERS: not a host:port address")
}

func TestLoadAPISettings_InvalidLogLevel(t *testing.T) {
	settings, err := loadAPI(map[string]string{"RADAR_LOG_LEVEL": "debug"})
	if err != nil || settings.Common.LogLevel != slog.LevelDebug {
		t.Fatalf("level = %v, error = %v", settings.Common.LogLevel, err)
	}
	settings, err = loadAPI(map[string]string{"RADAR_LOG_LEVEL": "loud"})
	if settings.Common.LogLevel != slog.LevelInfo {
		t.Fatalf("level = %v", settings.Common.LogLevel)
	}
	requireProblem(t, err, "RADAR_LOG_LEVEL: must be one of debug, info, warn, error")
}

func TestLoadAPISettings_HexKey(t *testing.T) {
	cases := []struct {
		name    string
		value   string
		problem string
	}{
		{name: "63 chars", value: sessionKey[1:], problem: "RADAR_SESSION_KEY: must be 64 hex characters"},
		{name: "non-hex", value: strings.Repeat("z", 64), problem: "RADAR_SESSION_KEY: must be 64 hex characters"},
		{name: "storage equal to session", value: storageKey, problem: "RADAR_SECRET_STORAGE_KEY: keys must differ"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := loadAPI(map[string]string{"RADAR_SESSION_KEY": testCase.value})
			requireProblem(t, err, testCase.problem)
		})
	}
	settings, err := loadAPI(nil)
	if err != nil || len(settings.Keys.SecretStorageKey) != 32 || len(settings.Keys.SecretTransportKey) != 32 {
		t.Fatalf("keys = %+v, error = %v", settings.Keys, err)
	}
}

func TestLoadAPISettings_HTTPGroup(t *testing.T) {
	settings, err := loadAPI(map[string]string{
		"RADAR_TRUSTED_PROXY_CIDRS":       "10.0.0.0/8",
		"RADAR_MAX_WEBSOCKETS_PER_TENANT": "5",
		"RADAR_QUERY_GRPC_TARGET":         "index:9000",
	})
	if err != nil || !slices.Equal(settings.HTTP.TrustedProxyCIDRs, []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}) {
		t.Fatalf("proxies = %v, error = %v", settings.HTTP.TrustedProxyCIDRs, err)
	}
	limits := settings.HTTP.Limits
	if settings.HTTP.Live.MaximumPerTenant != 5 || settings.GRPCClient.QueryTarget != "index:9000" || limits.LoginRequestsPerSecond != 10.0/60 || limits.LoginBurst != 10 {
		t.Fatalf("http = %+v, grpc = %+v", settings.HTTP, settings.GRPCClient)
	}
}

func TestReader_ReadSecret_Cases(t *testing.T) {
	directory := t.TempDir()
	unixFile := writeFile(t, directory, "unix", "file-secret\n")
	windowsFile := writeFile(t, directory, "windows", "file-secret\r\n")
	cases := []struct {
		name      string
		variables map[string]string
		value     string
		problem   string
	}{
		{name: "value only", variables: map[string]string{"RADAR_X": "value-secret"}, value: "value-secret"},
		{name: "file with line feed", variables: map[string]string{"RADAR_X_FILE": unixFile}, value: "file-secret"},
		{name: "file with carriage return", variables: map[string]string{"RADAR_X_FILE": windowsFile}, value: "file-secret"},
		{name: "both", variables: map[string]string{"RADAR_X": "a", "RADAR_X_FILE": unixFile}, problem: "RADAR_X: set either RADAR_X or RADAR_X_FILE"},
		{name: "neither", problem: "RADAR_X: required"},
		{name: "missing file", variables: map[string]string{"RADAR_X_FILE": filepath.Join(directory, "absent")}, problem: "RADAR_X_FILE: file not readable"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			reader := NewReader(buildLookup(testCase.variables))
			value := reader.ReadSecret("RADAR_X")
			if value != testCase.value || !matchesProblem(reader.ValidateValues(), testCase.problem) {
				t.Fatalf("value = %q, error = %v", value, reader.ValidateValues())
			}
		})
	}
}

func writeFile(t *testing.T, directory, name, content string) string {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func TestInvalidConfigurationError_HidesValues(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_SESSION_KEY": "s3cr3t-value"})
	if err == nil || strings.Contains(err.Error(), "s3cr3t-value") || !strings.Contains(err.Error(), "RADAR_SESSION_KEY") {
		t.Fatalf("error = %v", err)
	}
}

func TestReadStringList_Cases(t *testing.T) {
	reader := NewReader(buildLookup(map[string]string{"RADAR_X": "a, b,,c"}))
	if items := reader.ReadStringList("RADAR_X", "", 10); !slices.Equal(items, []string{"a", "b", "c"}) || reader.ValidateValues() != nil {
		t.Fatalf("items = %v, error = %v", items, reader.ValidateValues())
	}
	feeds := make([]string, 0, 201)
	for index := range 201 {
		feeds = append(feeds, "https://feeds.example.com/"+strconv.Itoa(index))
	}
	settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_FEED_URLS": strings.Join(feeds, ",")})))
	requireProblem(t, err, "RADAR_FEED_URLS: at most 200")
	if len(settings.Sources.FeedURLs) != 201 {
		t.Fatalf("feeds = %d", len(settings.Sources.FeedURLs))
	}
}

func TestLoadIngestSettings_Defaults(t *testing.T) {
	settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	sources := settings.Sources
	if err != nil || !slices.Equal(sources.Sources, signal.KnownSources()) || len(sources.JetstreamURLs) != 3 || sources.JetstreamIdleTimeout != 30*time.Second {
		t.Fatalf("sources = %+v, error = %v", sources, err)
	}
	if sources.HackerNewsBaseURL != "https://hacker-news.firebaseio.com/v0" || sources.GitHubBaseURL != "https://api.github.com" || sources.GitHubToken != "" {
		t.Fatalf("sources = %+v", sources)
	}
	if sources.HackerNewsPollInterval != 15*time.Second || sources.GitHubPollInterval != time.Minute || sources.FeedPollInterval != 5*time.Minute || len(sources.FeedURLs) != 0 {
		t.Fatalf("sources = %+v", sources)
	}
}

func TestLoadIngestSettings_PublishTuning(t *testing.T) {
	settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	if err != nil || settings.CursorInterval != 1000 || settings.Kafka.MaximumBufferedRecords != 50_000 {
		t.Fatalf("cursor interval = %d, buffered = %d, error = %v", settings.CursorInterval, settings.Kafka.MaximumBufferedRecords, err)
	}
	tuned := map[string]string{"RADAR_CURSOR_WRITE_INTERVAL": "1", "RADAR_KAFKA_MAX_BUFFERED_RECORDS": "1000000"}
	settings, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, tuned)))
	if err != nil || settings.CursorInterval != 1 || settings.Kafka.MaximumBufferedRecords != 1_000_000 {
		t.Fatalf("cursor interval = %d, buffered = %d, error = %v", settings.CursorInterval, settings.Kafka.MaximumBufferedRecords, err)
	}
	outOfRange := map[string]string{"RADAR_CURSOR_WRITE_INTERVAL": "0", "RADAR_KAFKA_MAX_BUFFERED_RECORDS": "1000001"}
	_, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, outOfRange)))
	requireProblem(t, err, "RADAR_CURSOR_WRITE_INTERVAL: out of range 1..1000000")
	requireProblem(t, err, "RADAR_KAFKA_MAX_BUFFERED_RECORDS: out of range 1..1000000")
}

func TestLoadIngestSettings_ProducerTuning(t *testing.T) {
	settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	if err != nil || settings.Kafka.ProducerLinger != 10*time.Millisecond || settings.Kafka.Compression != "snappy" || settings.Kafka.ProducerConnections != 1 {
		t.Fatalf("linger = %v, compression = %q, connections = %d, error = %v", settings.Kafka.ProducerLinger, settings.Kafka.Compression, settings.Kafka.ProducerConnections, err)
	}
	tuned := map[string]string{"RADAR_KAFKA_PRODUCER_LINGER": "25ms", "RADAR_KAFKA_COMPRESSION": "lz4", "RADAR_KAFKA_PRODUCER_CONNECTIONS": "4"}
	settings, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, tuned)))
	if err != nil || settings.Kafka.ProducerLinger != 25*time.Millisecond || settings.Kafka.Compression != "lz4" || settings.Kafka.ProducerConnections != 4 {
		t.Fatalf("linger = %v, compression = %q, connections = %d, error = %v", settings.Kafka.ProducerLinger, settings.Kafka.Compression, settings.Kafka.ProducerConnections, err)
	}
	_, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_KAFKA_PRODUCER_LINGER": "2s", "RADAR_KAFKA_COMPRESSION": "brotli", "RADAR_KAFKA_PRODUCER_CONNECTIONS": "17"})))
	requireProblem(t, err, "RADAR_KAFKA_PRODUCER_CONNECTIONS: out of range 1..16")
	requireProblem(t, err, "RADAR_KAFKA_PRODUCER_LINGER: out of range 0s..1s")
	requireProblem(t, err, "RADAR_KAFKA_COMPRESSION: must be one of none, gzip, snappy, lz4, zstd")
}

func TestLoadIngestSettings_UnknownSource(t *testing.T) {
	_, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_SOURCES": "bluesky,myspace"})))
	requireProblem(t, err, "RADAR_SOURCES: unknown source myspace")
}

func TestLoadIngestSettings_MissingCertificate(t *testing.T) {
	variables := withVariables(commonVariables, nil)
	delete(variables, "RADAR_TLS_CERT_FILE")
	_, err := LoadIngestSettings(NewReader(buildLookup(variables, redisVariables)))
	requireProblem(t, err, "RADAR_TLS_CERT_FILE: required")
}

func TestLoadMatchSettings_Defaults(t *testing.T) {
	settings, err := LoadMatchSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	if err != nil || settings.GRPCAddress != ":9000" || settings.Redis.PoolSize != 50 || settings.Kafka.Brokers[0] != "kafka:9093" {
		t.Fatalf("settings = %+v, error = %v", settings, err)
	}
}

func TestLoadEnrichSettings_Defaults(t *testing.T) {
	settings, err := LoadEnrichSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	classifier := settings.Classifier
	if err != nil || classifier.Protocol != "openai" || classifier.URL != "http://localhost:8081/v1" || classifier.Model != "qwen2.5-7b-instruct" {
		t.Fatalf("classifier = %+v, error = %v", classifier, err)
	}
	if classifier.Timeout != 30*time.Second || classifier.Concurrency != 4 || classifier.Attempts != 5 || classifier.QueueTimeout != time.Minute {
		t.Fatalf("classifier = %+v", classifier)
	}
}

func TestLoadEnrichSettings_ClassifierURL(t *testing.T) {
	cases := []struct {
		url      string
		problems []string
	}{
		{url: "https://api.openai.com/v1", problems: []string{"RADAR_CLASSIFIER_API_KEY: required when the classifier is not on the developer machine"}},
		{url: "http://host.docker.internal:8081/v1"},
		{url: "http://llama:8081/v1", problems: []string{
			"RADAR_CLASSIFIER_API_KEY: required when the classifier is not on the developer machine",
			"RADAR_CLASSIFIER_URL: http only on the developer machine",
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.url, func(t *testing.T) {
			_, err := LoadEnrichSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_CLASSIFIER_URL": testCase.url})))
			if testCase.problems == nil && err != nil || testCase.problems != nil && !slices.Equal(readProblems(t, err), testCase.problems) {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestLoadEnrichSettings_RemoteWithKey(t *testing.T) {
	settings, err := LoadEnrichSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{
		"RADAR_CLASSIFIER_URL": "https://api.anthropic.com/v1", "RADAR_CLASSIFIER_API_KEY": "classifier-key", "RADAR_CLASSIFIER_PROTOCOL": "anthropic",
	})))
	if err != nil || settings.Classifier.APIKey != "classifier-key" || settings.Classifier.URL != "https://api.anthropic.com/v1" {
		t.Fatalf("classifier = %+v, error = %v", settings.Classifier, err)
	}
}

func TestLoadEnrichSettings_Lease(t *testing.T) {
	settings, err := LoadEnrichSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	if err != nil || settings.Classifier.Lease != 510*time.Second {
		t.Fatalf("lease = %v, error = %v", settings.Classifier.Lease, err)
	}
	_, err = LoadEnrichSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_CLASSIFIER_LEASE": "60s"})))
	requireProblem(t, err, "RADAR_CLASSIFIER_LEASE: below the worst case of 510s")
}

func TestLoadIndexSettings_Defaults(t *testing.T) {
	settings, err := LoadIndexSettings(NewReader(buildLookup(commonVariables, databaseVariables)))
	if err != nil || settings.GRPCAddress != ":9000" || settings.Database.StatementTimeout != 5*time.Second || settings.Database.Password != "database-password" {
		t.Fatalf("settings = %+v, error = %v", settings, err)
	}
	if !slices.Equal(settings.ContentKeyStopWords, []string{"inc", "ltd", "llc", "gmbh", "remote", "senior", "junior"}) {
		t.Fatalf("stop words = %v", settings.ContentKeyStopWords)
	}
}

func TestLoadAlertSettings_OperatorDefaults(t *testing.T) {
	settings, err := LoadAlertSettings(NewReader(buildLookup(commonVariables, databaseVariables, map[string]string{"RADAR_SECRET_TRANSPORT_KEY": transportKey})))
	database, delivery := settings.Database, settings.Delivery
	if err != nil || database.StatementTimeout != 5*time.Second || database.ConnectionLifetime != 30*time.Minute {
		t.Fatalf("database = %+v, error = %v", database, err)
	}
	if delivery.Workers != 4 || delivery.Interval != time.Second || delivery.RuleFailureInterval != time.Minute {
		t.Fatalf("delivery = %+v", delivery)
	}
	if settings.Webhook.Timeout != 5*time.Second || settings.Webhook.MaximumAttempts != 8 || len(settings.SecretTransportKey) != 32 {
		t.Fatalf("webhook = %+v", settings.Webhook)
	}
}

func TestLoadArchiveSettings_Defaults(t *testing.T) {
	settings, err := LoadArchiveSettings(NewReader(buildLookup(commonVariables)))
	store, batch := settings.ObjectStore, settings.Batch
	if err != nil || store.URL != "" || store.Bucket != "radar-archive" || store.Region != "us-east-1" || batch.MaximumRecords != 10000 || batch.FlushInterval != 5*time.Minute {
		t.Fatalf("store = %+v, batch = %+v, error = %v", store, batch, err)
	}
}

func TestLoadArchiveSettings_InvalidBucket(t *testing.T) {
	_, err := LoadArchiveSettings(NewReader(buildLookup(commonVariables, map[string]string{"RADAR_OBJECT_STORE_BUCKET": "Radar_Archive"})))
	requireProblem(t, err, "RADAR_OBJECT_STORE_BUCKET: not a valid bucket name")
}

func provisionVariables() map[string]string {
	return map[string]string{
		"RADAR_ADMIN_DATABASE_URL":      "postgres://radar_admin@postgres:5432/radar?sslmode=verify-full",
		"RADAR_ADMIN_DATABASE_PASSWORD": "admin-password",
	}
}

func TestLoadProvisionSettings_Defaults(t *testing.T) {
	settings, err := LoadProvisionSettings(NewReader(buildLookup(commonVariables, provisionVariables())))
	if err != nil || settings.MinimumInsyncReplicas != 1 || settings.AdminDatabase.Password != "admin-password" || settings.MinIO.URL != "" {
		t.Fatalf("settings = %+v, error = %v", settings, err)
	}
}

func TestLoadProvisionSettings_MinIO(t *testing.T) {
	_, err := LoadProvisionSettings(NewReader(buildLookup(commonVariables, provisionVariables(), map[string]string{
		"RADAR_MINIO_URL": "https://minio:9000", "RADAR_MINIO_ROOT_USER": "minio-root",
	})))
	problems := readProblems(t, err)
	if !slices.Equal(problems, []string{"RADAR_MINIO_ARCHIVE_PASSWORD: required", "RADAR_MINIO_ROOT_PASSWORD: required"}) {
		t.Fatalf("problems = %v", problems)
	}
	settings, err := LoadProvisionSettings(NewReader(buildLookup(commonVariables, provisionVariables(), map[string]string{
		"RADAR_MINIO_URL": "https://minio:9000", "RADAR_MINIO_ROOT_USER": "minio-root", "RADAR_MINIO_ROOT_PASSWORD": "root-password", "RADAR_MINIO_ARCHIVE_PASSWORD": "archive-password",
	})))
	if err != nil || settings.MinIO.ArchivePassword != "archive-password" {
		t.Fatalf("minio = %+v, error = %v", settings.MinIO, err)
	}
}

func TestFormatDuration_SubSecond(t *testing.T) {
	if text := formatDuration(500 * time.Millisecond); text != "500ms" {
		t.Fatalf("text = %s", text)
	}
}

func TestLoadAPISettings_BurstEqualToRate(t *testing.T) {
	if _, err := loadAPI(map[string]string{"RADAR_RATE_LIMIT_RPS": "40", "RADAR_RATE_LIMIT_BURST": "40"}); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestTracingSettings_FormatEndpoint(t *testing.T) {
	endpoint := &url.URL{Scheme: "https", Host: "collector:4317"}
	if got := (TracingSettings{Endpoint: endpoint}).FormatEndpoint(); got != "https://collector:4317" {
		t.Fatalf("set = %q", got)
	}
	if got := (TracingSettings{}).FormatEndpoint(); got != "" {
		t.Fatalf("empty = %q", got)
	}
}

func TestLoadAPISettings_ProbeProfilingEnabled(t *testing.T) {
	settings, err := loadAPI(map[string]string{"RADAR_PROBE_PROFILING": "enabled"})
	if err != nil || !settings.Common.ProbeProfiling {
		t.Fatalf("profiling = %v, error = %v", settings.Common.ProbeProfiling, err)
	}
}

func TestLoadIngestSettings_NewSources(t *testing.T) {
	valid := map[string]string{
		"RADAR_DOCUMENT_TARGETS":   "greenhouse:acme,lever:beta-labs,structureddata:https://acme.dev/careers",
		"RADAR_ISSUE_REPOSITORIES": "remoteintech/remote-jobs#go,acme/jobs",
		"RADAR_THREAD_SELECTORS":   `whoishiring:^Ask HN: Who is hiring`,
		"RADAR_MASTODON_TAGS":      "mastodon.social#gojobs,Fosstodon.org#golang",
		"RADAR_FEED_URLS":          "https://golang.cafe/rss",
	}
	valid["RADAR_DOCUMENT_URL_TEMPLATES"] = "greenhouse=https://boards.test/{slug}/jobs"
	settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, valid)))
	targets := settings.Targets
	if targets.DocumentURLTemplates["greenhouse"] != "https://boards.test/{slug}/jobs" {
		t.Fatalf("templates = %v", targets.DocumentURLTemplates)
	}
	delete(valid, "RADAR_DOCUMENT_URL_TEMPLATES")
	settings, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, valid)))
	targets = settings.Targets
	if err != nil || !slices.Equal(targets.Documents["greenhouse"], []string{"acme"}) || !slices.Equal(targets.Documents["rss"], []string{"https://golang.cafe/rss"}) {
		t.Fatalf("documents = %v, error = %v", targets.Documents, err)
	}
	if targets.IssueRepositories[0] != (IssueRepositorySetting{Owner: "remoteintech", Name: "remote-jobs", Label: "go"}) || targets.IssueRepositories[1].Label != "" {
		t.Fatalf("repositories = %+v", targets.IssueRepositories)
	}
	if targets.ThreadSelectors[0].Author != "whoishiring" || !targets.ThreadSelectors[0].TitlePattern.MatchString("Ask HN: Who is hiring? (May 2026)") {
		t.Fatalf("selectors = %+v", targets.ThreadSelectors)
	}
	if targets.MastodonTags[1] != (MastodonTagSetting{Instance: "fosstodon.org", Tag: "golang"}) || targets.DocumentPollInterval != 15*time.Minute || targets.MastodonPollInterval != 2*time.Minute ||
		targets.Probe.Interval != 10*time.Minute || targets.Probe.Rate != 20 || targets.Probe.MaximumActiveTargets != 500 ||
		targets.DocumentURLTemplates["lever"] != "https://api.lever.co/v0/postings/{slug}?mode=json" || len(targets.DocumentURLTemplates) != len(target.SlugFormats()) {
		t.Fatalf("tags = %+v", targets)
	}
	cases := map[string]string{
		"RADAR_DOCUMENT_TARGETS=workday:acme":                   "RADAR_DOCUMENT_TARGETS: invalid target workday:acme",
		"RADAR_DOCUMENT_TARGETS=greenhouse:a/b":                 "RADAR_DOCUMENT_TARGETS: invalid target greenhouse:a/b",
		"RADAR_DOCUMENT_TARGETS=greenhouse":                     "RADAR_DOCUMENT_TARGETS: invalid target greenhouse",
		"RADAR_MASTODON_TAGS=10.0.0.1#golang":                   "RADAR_MASTODON_TAGS: invalid tag 10.0.0.1#golang",
		"RADAR_MASTODON_TAGS=evil.example/x#golang":             "RADAR_MASTODON_TAGS: invalid tag evil.example/x#golang",
		"RADAR_MASTODON_TAGS=mastodon.social#go-lang":           "RADAR_MASTODON_TAGS: invalid tag mastodon.social#go-lang",
		"RADAR_MASTODON_TAGS=localhost#golang":                  "RADAR_MASTODON_TAGS: invalid tag localhost#golang",
		"RADAR_ISSUE_REPOSITORIES=acme":                         "RADAR_ISSUE_REPOSITORIES: invalid repository acme",
		"RADAR_THREAD_SELECTORS=whoishiring:(":                  "RADAR_THREAD_SELECTORS: invalid selector whoishiring:(",
		"RADAR_THREAD_SELECTORS=:^Ask":                          "RADAR_THREAD_SELECTORS: invalid selector :^Ask",
		"RADAR_DOCUMENT_URL_TEMPLATES=rss=https://x/{slug}":     "RADAR_DOCUMENT_URL_TEMPLATES: invalid template rss=https://x/{slug}",
		"RADAR_DOCUMENT_URL_TEMPLATES=lever=http://x/{slug}":    "RADAR_DOCUMENT_URL_TEMPLATES: invalid template lever=http://x/{slug}",
		"RADAR_DOCUMENT_URL_TEMPLATES=lever=https://x/static":   "RADAR_DOCUMENT_URL_TEMPLATES: invalid template lever=https://x/static",
		"RADAR_DOCUMENT_URL_TEMPLATES=lever":                    "RADAR_DOCUMENT_URL_TEMPLATES: invalid template lever",
		"RADAR_DOCUMENT_URL_TEMPLATES=lever=https://%zz/{slug}": "RADAR_DOCUMENT_URL_TEMPLATES: invalid template lever=https://%zz/{slug}",
	}
	for assignment, problem := range cases {
		name, value, _ := strings.Cut(assignment, "=")
		_, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{name: value})))
		requireProblem(t, err, problem)
	}
}

func TestLoadAPISettings_TimingDefaults(t *testing.T) {
	settings, err := loadAPI(nil)
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	want := RetrySettings{BaseDelay: time.Second, MaximumDelay: 30 * time.Second}
	if settings.Common.ReadinessTimeout != 2*time.Second || settings.Common.Retry != want {
		t.Fatalf("common = %+v", settings.Common)
	}
	if settings.HTTP.Live.PingInterval != 30*time.Second || settings.HTTP.Live.WriteTimeout != 10*time.Second {
		t.Fatalf("live = %+v", settings.HTTP.Live)
	}
}

func TestLoadAPISettings_TimingOverrides(t *testing.T) {
	settings, err := loadAPI(map[string]string{
		"RADAR_READINESS_TIMEOUT": "5s", "RADAR_RETRY_BASE_DELAY": "200ms", "RADAR_RETRY_MAXIMUM_DELAY": "2m",
		"RADAR_LIVE_PING_INTERVAL": "15s", "RADAR_LIVE_WRITE_TIMEOUT": "3s",
	})
	want := RetrySettings{BaseDelay: 200 * time.Millisecond, MaximumDelay: 2 * time.Minute}
	if err != nil || settings.Common.ReadinessTimeout != 5*time.Second || settings.Common.Retry != want {
		t.Fatalf("common = %+v, error = %v", settings.Common, err)
	}
	if settings.HTTP.Live.PingInterval != 15*time.Second || settings.HTTP.Live.WriteTimeout != 3*time.Second {
		t.Fatalf("live = %+v", settings.HTTP.Live)
	}
	_, err = loadAPI(map[string]string{"RADAR_READINESS_TIMEOUT": "1m", "RADAR_RETRY_BASE_DELAY": "2m", "RADAR_RETRY_MAXIMUM_DELAY": "11m", "RADAR_LIVE_PING_INTERVAL": "500ms", "RADAR_LIVE_WRITE_TIMEOUT": "2m"})
	requireProblem(t, err, "RADAR_READINESS_TIMEOUT: out of range 100ms..30s")
	requireProblem(t, err, "RADAR_RETRY_BASE_DELAY: out of range 10ms..60s")
	requireProblem(t, err, "RADAR_RETRY_MAXIMUM_DELAY: out of range 1s..600s")
	requireProblem(t, err, "RADAR_LIVE_PING_INTERVAL: out of range 1s..600s")
	requireProblem(t, err, "RADAR_LIVE_WRITE_TIMEOUT: out of range 1s..60s")
}

func TestLoadIngestSettings_SourceTimeout(t *testing.T) {
	settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	if err != nil || settings.SourceTimeout != 30*time.Second {
		t.Fatalf("source timeout = %v, error = %v", settings.SourceTimeout, err)
	}
	settings, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_SOURCE_TIMEOUT": "45s"})))
	if err != nil || settings.SourceTimeout != 45*time.Second {
		t.Fatalf("source timeout = %v, error = %v", settings.SourceTimeout, err)
	}
	_, err = LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_SOURCE_TIMEOUT": "10m"})))
	requireProblem(t, err, "RADAR_SOURCE_TIMEOUT: out of range 1s..300s")
}

func TestLoadMatchSettings_SpikeInterval(t *testing.T) {
	settings, err := LoadMatchSettings(NewReader(buildLookup(commonVariables, redisVariables)))
	if err != nil || settings.SpikeInterval != time.Minute {
		t.Fatalf("spike interval = %v, error = %v", settings.SpikeInterval, err)
	}
	settings, err = LoadMatchSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_SPIKE_INTERVAL": "30s"})))
	if err != nil || settings.SpikeInterval != 30*time.Second {
		t.Fatalf("spike interval = %v, error = %v", settings.SpikeInterval, err)
	}
	_, err = LoadMatchSettings(NewReader(buildLookup(commonVariables, redisVariables, map[string]string{"RADAR_SPIKE_INTERVAL": "2h"})))
	requireProblem(t, err, "RADAR_SPIKE_INTERVAL: out of range 10s..3600s")
}

func TestLoadAPISettings_RetryBaseDelayAboveMaximum(t *testing.T) {
	_, err := loadAPI(map[string]string{"RADAR_RETRY_BASE_DELAY": "1m", "RADAR_RETRY_MAXIMUM_DELAY": "1s"})
	requireProblem(t, err, "RADAR_RETRY_BASE_DELAY: above RADAR_RETRY_MAXIMUM_DELAY")
	settings, err := loadAPI(map[string]string{"RADAR_RETRY_BASE_DELAY": "5s", "RADAR_RETRY_MAXIMUM_DELAY": "5s"})
	if err != nil || settings.Common.Retry.BaseDelay != settings.Common.Retry.MaximumDelay {
		t.Fatalf("retry = %+v, error = %v", settings.Common.Retry, err)
	}
}

func TestLoadSettings_TimingBoundaries(t *testing.T) {
	readAPI := func(overrides map[string]string, pick func(APISettings) time.Duration) (time.Duration, error) {
		settings, err := loadAPI(overrides)
		return pick(settings), err
	}
	scenarios := []struct {
		name     string
		variable string
		fallback time.Duration
		minimum  string
		maximum  string
		below    string
		problem  string
		read     func(map[string]string) (time.Duration, error)
	}{
		{"readiness timeout", "RADAR_READINESS_TIMEOUT", 2 * time.Second, "100ms", "30s", "99ms", "out of range 100ms..30s", func(overrides map[string]string) (time.Duration, error) {
			return readAPI(overrides, func(settings APISettings) time.Duration { return settings.Common.ReadinessTimeout })
		}},
		{"live ping interval", "RADAR_LIVE_PING_INTERVAL", 30 * time.Second, "1s", "10m", "999ms", "out of range 1s..600s", func(overrides map[string]string) (time.Duration, error) {
			return readAPI(overrides, func(settings APISettings) time.Duration { return settings.HTTP.Live.PingInterval })
		}},
		{"live write timeout", "RADAR_LIVE_WRITE_TIMEOUT", 10 * time.Second, "1s", "1m", "999ms", "out of range 1s..60s", func(overrides map[string]string) (time.Duration, error) {
			return readAPI(overrides, func(settings APISettings) time.Duration { return settings.HTTP.Live.WriteTimeout })
		}},
		{"source timeout", "RADAR_SOURCE_TIMEOUT", 30 * time.Second, "1s", "5m", "999ms", "out of range 1s..300s", func(overrides map[string]string) (time.Duration, error) {
			settings, err := LoadIngestSettings(NewReader(buildLookup(commonVariables, redisVariables, overrides)))
			return settings.SourceTimeout, err
		}},
		{"spike interval", "RADAR_SPIKE_INTERVAL", time.Minute, "10s", "1h", "9s", "out of range 10s..3600s", func(overrides map[string]string) (time.Duration, error) {
			settings, err := LoadMatchSettings(NewReader(buildLookup(commonVariables, redisVariables, overrides)))
			return settings.SpikeInterval, err
		}},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			if value, err := scenario.read(nil); err != nil || value != scenario.fallback {
				t.Fatalf("fallback = %v, error = %v", value, err)
			}
			for _, edge := range []string{scenario.minimum, scenario.maximum} {
				want, _ := time.ParseDuration(edge)
				if value, err := scenario.read(map[string]string{scenario.variable: edge}); err != nil || value != want {
					t.Fatalf("%s = %v, error = %v", edge, value, err)
				}
			}
			_, err := scenario.read(map[string]string{scenario.variable: scenario.below})
			requireProblem(t, err, scenario.variable+": "+scenario.problem)
		})
	}
}
