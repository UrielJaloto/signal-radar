package objectstore

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
)

const (
	dependencyName     = "objectstore"
	maximumObjectBytes = 256 << 20
	contentType        = "application/x-ndjson"
	keyPrefix          = "raw/"
)

var (
	ErrInsecureEndpoint = errors.New("object store endpoint must use https")
	ErrObjectNotFound   = errors.New("archive object not found")
)

type StoreSettings struct {
	EndpointURL string
	Bucket      string
	Region      string
	TLS         *tls.Config
}

type objectAPI interface {
	HeadBucket(ctx context.Context, input *s3.HeadBucketInput, options ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	PutObject(ctx context.Context, input *s3.PutObjectInput, options ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, input *s3.GetObjectInput, options ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	ListObjectsV2(ctx context.Context, input *s3.ListObjectsV2Input, options ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

type Store struct {
	settings StoreSettings
	client   objectAPI
}

type archivedLine struct {
	Partition  int32             `json:"partition"`
	Offset     int64             `json:"offset"`
	Key        []byte            `json:"key"`
	Value      []byte            `json:"value"`
	Headers    map[string]string `json:"headers,omitempty"`
	ReceivedAt time.Time         `json:"received_at"`
	IsReplayed bool              `json:"is_replayed,omitempty"`
}

func NewStore(settings StoreSettings) (*Store, error) {
	if err := validateEndpoint(settings.EndpointURL); err != nil {
		return nil, err
	}
	return &Store{settings: settings}, nil
}

func validateEndpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("parsing object store endpoint: %w", err)
	}
	if parsed.Scheme != "https" {
		return ErrInsecureEndpoint
	}
	return nil
}

func (s *Store) Name() string {
	return dependencyName
}

func (s *Store) Open(ctx context.Context) error {
	loaded, err := config.LoadDefaultConfig(ctx, config.WithRegion(s.settings.Region), config.WithHTTPClient(buildHTTPClient(s.settings.TLS)))
	if err != nil {
		return fmt.Errorf("loading aws configuration: %w", err)
	}
	s.client = s3.NewFromConfig(loaded, func(options *s3.Options) { applyEndpoint(options, s.settings.EndpointURL) })
	_, err = s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(s.settings.Bucket)})
	return wrapError("checking bucket "+s.settings.Bucket, err)
}

func (s *Store) Close(context.Context) error {
	return nil
}

func (s *Store) WriteBatch(ctx context.Context, batch archiving.ObjectBatch) error {
	body, err := encodeBatch(batch.Records)
	if err != nil {
		return err
	}
	first := batch.Records[0]
	key := buildHourPrefix(first.ReceivedAt) + strconv.Itoa(int(batch.Partition)) + "-" + strconv.FormatInt(first.Offset, 10) + ".ndjson.gz"
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.settings.Bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		ContentType: aws.String(contentType), ContentEncoding: aws.String("gzip"), ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
	})
	return wrapError("writing "+key, err)
}

func (s *Store) ListBatches(ctx context.Context, hour time.Time) ([]string, error) {
	input := &s3.ListObjectsV2Input{Bucket: aws.String(s.settings.Bucket), Prefix: aws.String(buildHourPrefix(hour))}
	pages := s3.NewListObjectsV2Paginator(s.client, input)
	var keys []string
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, wrapError("listing archive objects", err)
		}
		keys = appendObjectKeys(keys, page.Contents)
	}
	slices.Sort(keys)
	return keys, nil
}

func (s *Store) ReadBatch(ctx context.Context, key string) ([]archiving.ArchivedRecord, error) {
	output, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.settings.Bucket), Key: aws.String(key)})
	var missing *types.NoSuchKey
	if errors.As(err, &missing) {
		return nil, fmt.Errorf("reading %s: %w", key, ErrObjectNotFound)
	}
	if err != nil {
		return nil, wrapError("reading "+key, err)
	}
	defer output.Body.Close()
	records, err := decodeBatch(output.Body, maximumObjectBytes)
	if err != nil {
		return nil, fmt.Errorf("decoding %s: %w: %w", key, archiving.ErrCorruptedObject, err)
	}
	return records, nil
}

func encodeBatch(records []archiving.ArchivedRecord) ([]byte, error) {
	var buffer bytes.Buffer
	compressor := gzip.NewWriter(&buffer)
	encoder := json.NewEncoder(compressor)
	for _, record := range records {
		if err := encoder.Encode(archivedLine(record)); err != nil {
			return nil, fmt.Errorf("encoding archive record at offset %d: %w", record.Offset, err)
		}
	}
	err := compressor.Close()
	return buffer.Bytes(), err
}

func decodeBatch(body io.Reader, limit int64) ([]archiving.ArchivedRecord, error) {
	decompressor, err := gzip.NewReader(body)
	if err != nil {
		return nil, err
	}
	limited := &io.LimitedReader{R: decompressor, N: limit + 1}
	decoder := json.NewDecoder(limited)
	var records []archiving.ArchivedRecord
	for decoder.More() {
		var line archivedLine
		if err := decoder.Decode(&line); err != nil {
			return nil, err
		}
		records = append(records, archiving.ArchivedRecord(line))
	}
	if limited.N <= 0 {
		return nil, fmt.Errorf("object exceeds %d bytes", limit)
	}
	return records, nil
}

func buildHourPrefix(moment time.Time) string {
	return keyPrefix + moment.UTC().Format("2006/01/02/15") + "/"
}

func buildHTTPClient(tlsConfig *tls.Config) *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(func(transport *http.Transport) {
		if tlsConfig != nil {
			transport.TLSClientConfig = tlsConfig.Clone()
		}
	})
}

func applyEndpoint(options *s3.Options, endpoint string) {
	if endpoint != "" {
		options.BaseEndpoint = aws.String(endpoint)
		options.UsePathStyle = true
	}
}

func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	wrapped := fmt.Errorf("%s: %w", operation, err)
	var networkError net.Error
	if errors.As(err, &networkError) || errors.Is(err, context.DeadlineExceeded) {
		return &resilience.UnavailableError{Dependency: dependencyName, Cause: wrapped}
	}
	return wrapped
}

func appendObjectKeys(keys []string, objects []types.Object) []string {
	for _, object := range objects {
		keys = append(keys, aws.ToString(object.Key))
	}
	return keys
}
