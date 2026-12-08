package config

import (
	"net/netip"
	"time"
)

const (
	defaultContentKeyStopWords  = "inc,ltd,llc,gmbh,remote,senior,junior"
	maximumContentKeyStopWords  = 200
	defaultJetstreamIdleTimeout = 30 * time.Second
	defaultCursorWriteInterval  = 1000
	maximumCursorWriteInterval  = 1_000_000
	defaultJetstreamURLs        = "wss://jetstream.us-east.bsky.network/subscribe,wss://jetstream.us-west.bsky.network/subscribe,wss://jetstream2.us-east.bsky.network/subscribe"
)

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
	Targets        TargetSettings
	CursorInterval int
	SourceTimeout  time.Duration
}

type MatchSettings struct {
	Common        CommonSettings
	TLS           TLSSettings
	Kafka         KafkaSettings
	Redis         RedisSettings
	GRPCAddress   string
	SpikeInterval time.Duration
}

type EnrichSettings struct {
	Common     CommonSettings
	TLS        TLSSettings
	Kafka      KafkaSettings
	Redis      RedisSettings
	Classifier ClassifierSettings
}

type IndexSettings struct {
	Common              CommonSettings
	TLS                 TLSSettings
	Kafka               KafkaSettings
	Database            DatabaseSettings
	GRPCAddress         string
	ContentKeyStopWords []string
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
		SourceTimeout: reader.ReadDuration("RADAR_SOURCE_TIMEOUT", DurationRule{Fallback: 30 * time.Second, Minimum: time.Second, Maximum: 5 * time.Minute}),
	}
	settings.Targets = readTargetSettings(reader, settings.Sources.FeedURLs)
	return settings, reader.ValidateValues()
}

func LoadMatchSettings(reader *Reader) (MatchSettings, error) {
	settings := MatchSettings{
		Common: readCommonSettings(reader), TLS: readTLSSettings(reader), Kafka: readKafkaSettings(reader),
		Redis: readRedisSettings(reader), GRPCAddress: readGRPCAddress(reader),
		SpikeInterval: reader.ReadDuration("RADAR_SPIKE_INTERVAL", DurationRule{Fallback: time.Minute, Minimum: 10 * time.Second, Maximum: time.Hour}),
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
		ContentKeyStopWords: reader.ReadStringList("RADAR_CONTENT_KEY_STOP_WORDS", defaultContentKeyStopWords, maximumContentKeyStopWords),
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
