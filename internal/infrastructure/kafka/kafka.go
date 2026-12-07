package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

const (
	dependencyName       = "kafka"
	maximumBatchBytes    = 1 << 20
	maximumBufferedBytes = 64 << 20
	outboxTransaction    = "radar-api-outbox"
)

var (
	ErrMissingTLS         = errors.New("kafka connection requires a tls configuration")
	ErrUnknownCompression = errors.New("unknown kafka compression codec")
)

var compressionCodecs = map[string]kgo.CompressionCodec{
	"none": kgo.NoCompression(), "gzip": kgo.GzipCompression(), "snappy": kgo.SnappyCompression(),
	"lz4": kgo.Lz4Compression(), "zstd": kgo.ZstdCompression(),
}

type ConnectionSettings struct {
	Brokers                []string
	ClientID               string
	Username               string
	Password               string
	TLS                    *tls.Config
	MaximumBufferedRecords int
	ProducerLinger         time.Duration
	Compression            string
	ProducerConnections    int
}

type Connection struct {
	client    *kgo.Client
	producers []*kgo.Client
	settings  ConnectionSettings
}

type TopicNames struct {
	Raw          string
	Matched      string
	DeadLetter   string
	Enriched     string
	Watches      string
	AlertRules   string
	Targets      string
	RuleFailures string
	Spikes       string
	prefix       string
}

func NewConnection(settings ConnectionSettings) (*Connection, error) {
	connections := max(1, settings.ProducerConnections)
	shared := settings
	shared.MaximumBufferedRecords = max(1, settings.MaximumBufferedRecords/connections)
	options, err := BuildClientOptions(shared)
	if err != nil {
		return nil, err
	}
	options = append(options, kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerBatchMaxBytes(maximumBatchBytes),
		kgo.MaxBufferedBytes(max(maximumBatchBytes, maximumBufferedBytes/connections)))
	producers := make([]*kgo.Client, 0, connections)
	for range cap(producers) {
		client, err := newClient("producer", options...)
		if err != nil {
			closeClients(producers)
			return nil, err
		}
		producers = append(producers, client)
	}
	return &Connection{client: producers[0], producers: producers, settings: settings}, nil
}

func closeClients(clients []*kgo.Client) {
	for _, client := range clients {
		client.Close()
	}
}

func newClient(purpose string, options ...kgo.Opt) (*kgo.Client, error) {
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("creating kafka %s client: %w", purpose, err)
	}
	return client, nil
}

func BuildClientOptions(settings ConnectionSettings) ([]kgo.Opt, error) {
	if settings.TLS == nil {
		return nil, ErrMissingTLS
	}
	codec, isKnown := compressionCodecs[settings.Compression]
	if !isKnown {
		return nil, fmt.Errorf("%w: %q", ErrUnknownCompression, settings.Compression)
	}
	clientConfig := settings.TLS.Clone()
	clientConfig.MinVersion = tls.VersionTLS13
	mechanism := scram.Auth{User: settings.Username, Pass: settings.Password}.AsSha512Mechanism()
	return []kgo.Opt{
		kgo.SeedBrokers(settings.Brokers...), kgo.ClientID(settings.ClientID),
		kgo.DialTLSConfig(clientConfig), kgo.SASL(mechanism), kgo.MaxBufferedRecords(settings.MaximumBufferedRecords),
		kgo.ProducerLinger(settings.ProducerLinger), kgo.ProducerBatchCompression(codec),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(kgo.KafkaHasher(hashKey))),
	}, nil
}

func (c *Connection) Name() string {
	return dependencyName
}

func (c *Connection) Open(ctx context.Context) error {
	return wrapError("pinging kafka", c.client.Ping(ctx))
}

func (c *Connection) Close(ctx context.Context) error {
	var failures []error
	for _, producer := range c.producers {
		failures = append(failures, producer.Flush(ctx))
	}
	closeClients(c.producers)
	return wrapError("flushing kafka producer", errors.Join(failures...))
}

func NewTopicNames(prefix string) TopicNames {
	return TopicNames{
		Raw: prefix + "signals.raw", Matched: prefix + "signals.matched", DeadLetter: prefix + "signals.matched.dlq",
		Enriched: prefix + "signals.enriched", Watches: prefix + "catalog.watches", AlertRules: prefix + "catalog.alert-rules",
		Targets:      prefix + "catalog.targets",
		RuleFailures: prefix + "alerting.rule-failures", Spikes: prefix + "trends.spikes", prefix: prefix,
	}
}

func (topics TopicNames) PrefixName(name string) string {
	return topics.prefix + name
}

func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	wrapped := fmt.Errorf("%s: %w", operation, err)
	if isUnavailable(err) {
		return &resilience.UnavailableError{Dependency: dependencyName, Cause: wrapped}
	}
	return wrapped
}

func isUnavailable(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, kgo.ErrClientClosed) || errors.Is(err, kgo.ErrMaxBuffered)
}
