package consumer

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	contentTypeHeader   = "content-type"
	protobufContentType = "application/x-protobuf"
	outboxIDHeader      = "outbox-id"
	replayedHeader      = "replayed"
	keySeparator        = ":"
)

var (
	ErrMissingTLS      = errors.New("kafka consumer requires a tls configuration")
	ErrConsumerStalled = errors.New("kafka consumer stalled")
	errMalformed       = errors.New("malformed record")
	legacyDecoding     = protojson.UnmarshalOptions{DiscardUnknown: true}
	protobufDecoding   = proto.UnmarshalOptions{DiscardUnknown: true}
)

type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Timestamp time.Time
}

type ClientSettings struct {
	Brokers  []string
	ClientID string
	Username string
	Password string
	TLS      *tls.Config
}

type BatchResult struct {
	CommitOffsets    map[int32]int64
	PausedPartitions []int32
	PauseCause       error
}

type BatchHandler interface {
	HandleBatch(ctx context.Context, records []Record) (BatchResult, error)
}

type RevocationHandler interface {
	RevokePartitions(partitions []int32)
}

type Gate interface {
	WaitUntilCaughtUp(ctx context.Context) error
}

type TraceExtractor interface {
	ExtractHeaders(ctx context.Context, headers map[string]string) context.Context
}

type LagRecorder interface {
	RecordLag(topic string, partition int32, lag int64)
}

type SkipRecorder interface {
	RecordSkipped(topic, reason string)
}

type BatchRecorder interface {
	ObserveBatchDuration(topic string, duration time.Duration)
	CountPause(topic, reason string)
}

type SecretDecrypter interface {
	Decrypt(sealed []byte) ([]byte, error)
}

type readerClock interface {
	Now() time.Time
	After(duration time.Duration) <-chan time.Time
	NewTicker(duration time.Duration) (<-chan time.Time, func())
}

func buildClientOptions(settings ClientSettings) ([]kgo.Opt, error) {
	if settings.TLS == nil {
		return nil, ErrMissingTLS
	}
	clientConfig := settings.TLS.Clone()
	clientConfig.MinVersion = tls.VersionTLS13
	mechanism := scram.Auth{User: settings.Username, Pass: settings.Password}.AsSha512Mechanism()
	return []kgo.Opt{
		kgo.SeedBrokers(settings.Brokers...), kgo.ClientID(settings.ClientID), kgo.DialTLSConfig(clientConfig), kgo.SASL(mechanism),
	}, nil
}

func toRecord(record *kgo.Record) Record {
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return Record{
		Topic: record.Topic, Partition: record.Partition, Offset: record.Offset, Key: record.Key, Value: record.Value,
		Headers: headers, Timestamp: record.Timestamp,
	}
}

func collectRecords(fetches kgo.Fetches) []Record {
	var records []Record
	fetches.EachRecord(func(record *kgo.Record) {
		records = append(records, toRecord(record))
	})
	return records
}

func decodeEvent(record Record, message proto.Message) error {
	decode := legacyDecoding.Unmarshal
	if record.Headers[contentTypeHeader] == protobufContentType {
		decode = protobufDecoding.Unmarshal
	}
	if err := decode(record.Value, message); err != nil {
		return fmt.Errorf("%w: %s partition %d offset %d: %w", errMalformed, record.Topic, record.Partition, record.Offset, err)
	}
	return nil
}

func splitKey(key []byte) (string, string, error) {
	first, second, isSplit := strings.Cut(string(key), keySeparator)
	if !isSplit || first == "" || second == "" {
		return "", "", fmt.Errorf("%w: key %q", errMalformed, key)
	}
	return first, second, nil
}

func isPausing(err error) bool {
	var outage interface{ Unavailable() bool }
	return errors.As(err, &outage) && outage.Unavailable()
}

func commitEveryOffset(records []Record) BatchResult {
	offsets := map[int32]int64{}
	for _, record := range records {
		offsets[record.Partition] = max(offsets[record.Partition], record.Offset+1)
	}
	return BatchResult{CommitOffsets: offsets}
}

func listPartitions(records []Record) []int32 {
	partitions := make([]int32, 0, len(records))
	for _, record := range records {
		if !slices.Contains(partitions, record.Partition) {
			partitions = append(partitions, record.Partition)
		}
	}
	return partitions
}

func settleWhole(records []Record, err error) (BatchResult, error) {
	switch {
	case err == nil:
		return commitEveryOffset(records), nil
	case isPausing(err):
		return BatchResult{PausedPartitions: listPartitions(records), PauseCause: err}, nil
	}
	return BatchResult{}, err
}

func settleEach(records []Record, failures []error, pauses func(error) bool) (BatchResult, error) {
	result := BatchResult{CommitOffsets: map[int32]int64{}}
	for index, record := range records {
		if slices.Contains(result.PausedPartitions, record.Partition) {
			continue
		}
		switch failure := failures[index]; {
		case failure == nil:
			result.CommitOffsets[record.Partition] = record.Offset + 1
		case pauses(failure):
			result.PausedPartitions = append(result.PausedPartitions, record.Partition)
			result.PauseCause = cmp.Or(result.PauseCause, failure)
		default:
			return BatchResult{}, failure
		}
	}
	return result, nil
}
