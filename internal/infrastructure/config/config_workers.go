package config

import (
	"net/netip"
	"slices"
	"time"
)

const (
	defaultJetstreamIdleTimeout = 30 * time.Second
	defaultCursorWriteInterval  = 1000
	maximumCursorWriteInterval  = 1_000_000
	defaultSources              = "bluesky,hackernews,github,feed"
	defaultJetstreamURLs        = "wss://jetstream.us-east.bsky.network/subscribe,wss://jetstream.us-west.bsky.network/subscribe,wss://jetstream2.us-east.bsky.network/subscribe"
)

var knownSources = []string{"bluesky", "hackernews", "github", "feed"}

type SourceSettings struct {
	Sources                []string
	JetstreamURLs          []string
	JetstreamIdleTimeout   time.Duration
	HackerNewsBaseURL      string
	HackerNewsPollInterval time.Duration
	GitHubBaseURL          string
	GitHubPollInterval     time.Duration
	GitHubToken            string
	FeedURLs               []string
	FeedPollInterval       time.Duration
}

type ClassifierSettings struct {
	Protocol          string
	URL               string
	Model             string
	APIKey            string
	Timeout           time.Duration
	Concurrency       int
	Attempts          int
	MaximumRetryAfter time.Duration
	QueueTimeout      time.Duration
	Lease             time.Duration
}

type WebhookSettings struct {
	Timeout         time.Duration
	AllowedCIDRs    []netip.Prefix
	CAFile          string
	MaximumAttempts int
}

type DeliverySettings struct {
	Workers             int
	Interval            time.Duration
	RuleFailureInterval time.Duration
}

type ObjectStoreSettings struct {
	URL    string
	Bucket string
	Region string
}

type ArchiveBatchSettings struct {
	MaximumRecords int
	FlushInterval  time.Duration
}

type MinIOSettings struct {
	URL             string
	RootUser        string
	RootPassword    string
	ArchivePassword string
}

type IngestSettings struct {
	Common         CommonSettings
	TLS            TLSSettings
	Kafka          KafkaSettings
	Redis          RedisSettings
	Sources        SourceSettings
	CursorInterval int
}

type MatchSettings struct {
	Common      CommonSettings
	TLS         TLSSettings
	Kafka       KafkaSettings
	Redis       RedisSettings
	GRPCAddress string
}

type EnrichSettings struct {
	Common     CommonSettings
	TLS        TLSSettings
	Kafka      KafkaSettings
	Redis      RedisSettings
	Classifier ClassifierSettings
}

type IndexSettings struct {
	Common      CommonSettings
	TLS         TLSSettings
	Kafka       KafkaSettings
	Database    DatabaseSettings
	GRPCAddress string
}

type AlertSettings struct {
	Common             CommonSettings
	TLS                TLSSettings
	Kafka              KafkaSettings
	Database           DatabaseSettings
	GRPCAddress        string
	Webhook            WebhookSettings
	Delivery           DeliverySettings
	SecretTransportKey []byte
}

type ArchiveSettings struct {
	Common      CommonSettings
	TLS         TLSSettings
	Kafka       KafkaSettings
	ObjectStore ObjectStoreSettings
	Batch       ArchiveBatchSettings
}

type ProvisionSettings struct {
	Common                CommonSettings
	TLS                   TLSSettings
	Kafka                 KafkaSettings
	MinimumInsyncReplicas int
	AdminDatabase         DatabaseSettings
	MinIO                 MinIOSettings
	ObjectStore           ObjectStoreSettings
}

func LoadIngestSettings(reader *Reader) (IngestSettings, error) {
	settings := IngestSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		Redis: readRedisSettings(reader), Sources: readSourceSettings(reader),
		CursorInterval: reader.ReadInteger("RADAR_CURSOR_WRITE_INTERVAL", IntegerRule{
			Fallback: defaultCursorWriteInterval, Minimum: 1, Maximum: maximumCursorWriteInterval,
		}),
	}
	return settings, reader.ValidateValues()
}

func LoadMatchSettings(reader *Reader) (MatchSettings, error) {
	settings := MatchSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		Redis: readRedisSettings(reader), GRPCAddress: readGRPCAddress(reader),
	}
	return settings, reader.ValidateValues()
}

func LoadEnrichSettings(reader *Reader) (EnrichSettings, error) {
	settings := EnrichSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		Redis: readRedisSettings(reader), Classifier: readClassifierSettings(reader),
	}
	return settings, reader.ValidateValues()
}

func LoadIndexSettings(reader *Reader) (IndexSettings, error) {
	settings := IndexSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		Database: readDatabaseSettings(reader, "RADAR_"), GRPCAddress: readGRPCAddress(reader),
	}
	return settings, reader.ValidateValues()
}

func LoadAlertSettings(reader *Reader) (AlertSettings, error) {
	settings := AlertSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		Database: readDatabaseSettings(reader, "RADAR_"), GRPCAddress: readGRPCAddress(reader),
		Webhook: readWebhookSettings(reader), Delivery: readDeliverySettings(reader),
		SecretTransportKey: reader.ReadKey("RADAR_SECRET_TRANSPORT_KEY"),
	}
	return settings, reader.ValidateValues()
}

func LoadArchiveSettings(reader *Reader) (ArchiveSettings, error) {
	settings := ArchiveSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		ObjectStore: readObjectStoreSettings(reader), Batch: readArchiveBatchSettings(reader),
	}
	return settings, reader.ValidateValues()
}

func LoadProvisionSettings(reader *Reader) (ProvisionSettings, error) {
	settings := ProvisionSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		MinimumInsyncReplicas: reader.ReadInteger("RADAR_KAFKA_MIN_INSYNC_REPLICAS", IntegerRule{Fallback: 1, Minimum: 1, Maximum: 3}),
		AdminDatabase:         readDatabaseSettings(reader, "RADAR_ADMIN_"),
		MinIO:                 readMinIOSettings(reader),
		ObjectStore:           readObjectStoreSettings(reader),
	}
	return settings, reader.ValidateValues()
}

func readSourceSettings(reader *Reader) SourceSettings {
	sources := reader.ReadStringList("RADAR_SOURCES", defaultSources, len(knownSources))
	for _, source := range sources {
		if !slices.Contains(knownSources, source) {
			reader.addProblem("RADAR_SOURCES", "unknown source "+source)
		}
	}
	token, _ := reader.ReadOptionalSecret("RADAR_GITHUB_TOKEN")
	return SourceSettings{
		Sources:                sources,
		JetstreamURLs:          readURLList(reader, "RADAR_JETSTREAM_URLS", defaultJetstreamURLs, "wss"),
		JetstreamIdleTimeout:   reader.ReadDuration("RADAR_JETSTREAM_IDLE_TIMEOUT", DurationRule{Fallback: defaultJetstreamIdleTimeout, Minimum: 5 * time.Second, Maximum: 5 * time.Minute}),
		HackerNewsBaseURL:      formatURL(reader.ReadURL("RADAR_HACKERNEWS_BASE_URL", "https://hacker-news.firebaseio.com/v0", "http", "https")),
		HackerNewsPollInterval: reader.ReadDuration("RADAR_HACKERNEWS_POLL_INTERVAL", DurationRule{Fallback: 15 * time.Second, Minimum: 5 * time.Second, Maximum: 5 * time.Minute}),
		GitHubBaseURL:          formatURL(reader.ReadURL("RADAR_GITHUB_BASE_URL", "https://api.github.com", "http", "https")),
		GitHubPollInterval:     reader.ReadDuration("RADAR_GITHUB_POLL_INTERVAL", DurationRule{Fallback: time.Minute, Minimum: 10 * time.Second, Maximum: 10 * time.Minute}),
		GitHubToken:            token,
		FeedURLs:               readURLList(reader, "RADAR_FEED_URLS", "", "https"),
		FeedPollInterval:       reader.ReadDuration("RADAR_FEED_POLL_INTERVAL", DurationRule{Fallback: 5 * time.Minute, Minimum: time.Minute, Maximum: time.Hour}),
	}
}

func readURLList(reader *Reader, name, fallback, scheme string) []string {
	items := reader.ReadStringList(name, fallback, maximumFeedURLs)
	for _, item := range items {
		reader.parseURL(name, item, []string{scheme})
	}
	return items
}

func readClassifierSettings(reader *Reader) ClassifierSettings {
	settings := ClassifierSettings{
		Protocol:          reader.ReadChoice("RADAR_CLASSIFIER_PROTOCOL", "openai", "openai", "anthropic"),
		Model:             reader.ReadString("RADAR_CLASSIFIER_MODEL", "qwen2.5-7b-instruct"),
		Timeout:           reader.ReadDuration("RADAR_CLASSIFIER_TIMEOUT", DurationRule{Fallback: 30 * time.Second, Minimum: time.Second, Maximum: 2 * time.Minute}),
		Concurrency:       reader.ReadInteger("RADAR_CLASSIFIER_CONCURRENCY", IntegerRule{Fallback: 4, Minimum: 1, Maximum: 64}),
		Attempts:          reader.ReadInteger("RADAR_CLASSIFIER_ATTEMPTS", IntegerRule{Fallback: 5, Minimum: 1, Maximum: 10}),
		MaximumRetryAfter: reader.ReadDuration("RADAR_CLASSIFIER_MAXIMUM_RETRY_AFTER", DurationRule{Fallback: time.Minute, Minimum: time.Second, Maximum: 5 * time.Minute}),
		QueueTimeout:      reader.ReadDuration("RADAR_CLASSIFIER_QUEUE_TIMEOUT", DurationRule{Fallback: time.Minute, Minimum: time.Second, Maximum: 5 * time.Minute}),
	}
	settings.URL, settings.APIKey = readClassifierEndpoint(reader)
	settings.Lease = readClassifierLease(reader, settings)
	return settings
}

func readClassifierEndpoint(reader *Reader) (string, string) {
	address := reader.ReadURL("RADAR_CLASSIFIER_URL", "http://localhost:8081/v1", "http", "https")
	key, hasKey := reader.ReadOptionalSecret("RADAR_CLASSIFIER_API_KEY")
	if address == nil || isDeveloperHost(address) {
		return formatURL(address), key
	}
	if address.Scheme != "https" {
		reader.addProblem("RADAR_CLASSIFIER_URL", "http only on the developer machine")
	}
	if !hasKey {
		reader.addProblem("RADAR_CLASSIFIER_API_KEY", "required when the classifier is not on the developer machine")
	}
	return address.String(), key
}

func readClassifierLease(reader *Reader, settings ClassifierSettings) time.Duration {
	worstCase := time.Duration(settings.Attempts)*(settings.Timeout+settings.MaximumRetryAfter) + settings.QueueTimeout
	lease := reader.ReadDuration("RADAR_CLASSIFIER_LEASE", DurationRule{Fallback: worstCase, Minimum: time.Second, Maximum: 24 * time.Hour})
	if lease < worstCase {
		reader.addProblem("RADAR_CLASSIFIER_LEASE", "below the worst case of "+formatDuration(worstCase))
	}
	return lease
}

func readWebhookSettings(reader *Reader) WebhookSettings {
	return WebhookSettings{
		Timeout:         reader.ReadDuration("RADAR_WEBHOOK_TIMEOUT", DurationRule{Fallback: 5 * time.Second, Minimum: time.Second, Maximum: 30 * time.Second}),
		AllowedCIDRs:    reader.ReadPrefixList("RADAR_WEBHOOK_ALLOWED_CIDRS", maximumListItems),
		CAFile:          reader.ReadString("RADAR_WEBHOOK_CA_FILE", ""),
		MaximumAttempts: reader.ReadInteger("RADAR_WEBHOOK_MAX_ATTEMPTS", IntegerRule{Fallback: 8, Minimum: 1, Maximum: 8}),
	}
}

func readDeliverySettings(reader *Reader) DeliverySettings {
	return DeliverySettings{
		Workers:             reader.ReadInteger("RADAR_DELIVERY_WORKERS", IntegerRule{Fallback: 4, Minimum: 1, Maximum: 64}),
		Interval:            reader.ReadDuration("RADAR_DELIVERY_INTERVAL", DurationRule{Fallback: time.Second, Minimum: 100 * time.Millisecond, Maximum: time.Minute}),
		RuleFailureInterval: reader.ReadDuration("RADAR_RULE_FAILURE_INTERVAL", DurationRule{Fallback: time.Minute, Minimum: 10 * time.Second, Maximum: time.Hour}),
	}
}

func readObjectStoreSettings(reader *Reader) ObjectStoreSettings {
	bucket := reader.ReadString("RADAR_OBJECT_STORE_BUCKET", "radar-archive")
	if !bucketPattern.MatchString(bucket) {
		reader.addProblem("RADAR_OBJECT_STORE_BUCKET", "not a valid bucket name")
	}
	return ObjectStoreSettings{
		URL:    formatURL(reader.ReadURL("RADAR_OBJECT_STORE_URL", "", "http", "https")),
		Bucket: bucket,
		Region: reader.ReadString("RADAR_OBJECT_STORE_REGION", "us-east-1"),
	}
}

func readArchiveBatchSettings(reader *Reader) ArchiveBatchSettings {
	return ArchiveBatchSettings{
		MaximumRecords: reader.ReadInteger("RADAR_ARCHIVE_MAX_RECORDS", IntegerRule{Fallback: 10000, Minimum: 1, Maximum: 100000}),
		FlushInterval:  reader.ReadDuration("RADAR_ARCHIVE_FLUSH_INTERVAL", DurationRule{Fallback: 5 * time.Minute, Minimum: time.Second, Maximum: time.Hour}),
	}
}

func readMinIOSettings(reader *Reader) MinIOSettings {
	address := reader.ReadURL("RADAR_MINIO_URL", "", "https")
	if address == nil {
		return MinIOSettings{}
	}
	return MinIOSettings{
		URL:             address.String(),
		RootUser:        reader.RequireString("RADAR_MINIO_ROOT_USER"),
		RootPassword:    reader.ReadSecret("RADAR_MINIO_ROOT_PASSWORD"),
		ArchivePassword: reader.ReadSecret("RADAR_MINIO_ARCHIVE_PASSWORD"),
	}
}
