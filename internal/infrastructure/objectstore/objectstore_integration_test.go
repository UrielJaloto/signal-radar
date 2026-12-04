//go:build integration

package objectstore

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/minio/madmin-go/v4"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
)

const testEndpoint = "https://localhost:19000"

var secretsFolder = filepath.Join("..", "..", "..", "env")

func readEnvironmentSecret(t *testing.T, name string) string {
	t.Helper()
	if value, isSet := os.LookupEnv(name); isSet {
		return value
	}
	file, err := os.Open(filepath.Join(secretsFolder, ".env"))
	if err != nil {
		t.Fatalf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %v", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if value, isFound := strings.CutPrefix(scanner.Text(), name+"="); isFound {
			return value
		}
	}
	t.Fatalf("env/.env has no %s", name)
	return ""
}

func readArchivePassword(t *testing.T) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(secretsFolder, "secrets", "minio", "credentials"))
	if err != nil {
		t.Fatalf("archive credentials missing: %v", err)
	}
	for _, line := range strings.Split(string(content), "\n") {
		if value, isFound := strings.CutPrefix(line, "aws_secret_access_key = "); isFound {
			return strings.TrimSpace(value)
		}
	}
	t.Fatal("archive credentials have no secret key")
	return ""
}

func loadTLS(t *testing.T) *tls.Config {
	t.Helper()
	config, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: filepath.Join(secretsFolder, "secrets", "tls", "minio", "ca.crt")})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	return config
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func uniqueBucket(t *testing.T) string {
	t.Helper()
	random := make([]byte, 4)
	_, _ = rand.Read(random)
	return "radar-test-" + hex.EncodeToString(random)
}

func provisionerSettings(t *testing.T, bucket string) ProvisionerSettings {
	t.Helper()
	return ProvisionerSettings{
		EndpointURL: testEndpoint, Bucket: bucket, Region: "us-east-1", TLS: loadTLS(t),
		RootUser: readEnvironmentSecret(t, "RADAR_MINIO_ROOT_USER"), RootPassword: readEnvironmentSecret(t, "RADAR_MINIO_ROOT_PASSWORD"),
		ArchivePassword: readArchivePassword(t),
	}
}

func provisionBucket(t *testing.T) string {
	t.Helper()
	bucket := uniqueBucket(t)
	provisioner, err := NewObjectProvisioner(provisionerSettings(t, bucket))
	if err != nil {
		t.Fatalf("provisioner: %v", err)
	}
	if err := provisioner.ProvisionObjects(testContext(t)); err != nil {
		t.Fatalf("minio is down, run docker compose -f env/compose.yaml up -d --wait minio: %v", err)
	}
	t.Cleanup(func() { removeBucket(provisioner, bucket) })
	return bucket
}

func removeBucket(provisioner *ObjectProvisioner, bucket string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client := provisioner.buckets.(*s3.Client)
	pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			break
		}
		for _, object := range page.Contents {
			_, _ = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: object.Key})
		}
	}
	_, _ = client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
	admin := provisioner.admin.(*madmin.AdminClient)
	_, _ = admin.DetachPolicy(ctx, madmin.PolicyAssociationReq{Policies: []string{bucket + "-archive"}, User: archiveUser})
	_ = admin.RemoveCannedPolicy(ctx, bucket+"-archive")
}

func openArchiveStore(t *testing.T, bucket string) *Store {
	t.Helper()
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(secretsFolder, "secrets", "minio", "credentials"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "config"))
	t.Setenv("AWS_PROFILE", "default")
	store, err := NewStore(StoreSettings{EndpointURL: testEndpoint, Bucket: bucket, Region: "us-east-1", TLS: loadTLS(t)})
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	if err := store.Open(testContext(t)); err != nil {
		t.Fatalf("open: %v", err)
	}
	return store
}

func buildBatch(partition int32, firstOffset int64, count int) archiving.ObjectBatch {
	batch := archiving.ObjectBatch{Partition: partition}
	for index := range count {
		batch.Records = append(batch.Records, archiving.ArchivedRecord{
			Partition: partition, Offset: firstOffset + int64(index), Key: []byte(fmt.Sprintf("hackernews:%d", index)),
			Value: []byte(`{"version":1}`), Headers: map[string]string{"traceparent": "00-abc"}, ReceivedAt: batchTime.Add(time.Duration(index) * time.Second),
		})
	}
	return batch
}

func TestStore_WriteBatch_RoundTrip(t *testing.T) {
	store := openArchiveStore(t, provisionBucket(t))
	batch := buildBatch(2, 10, 3)
	if err := store.WriteBatch(testContext(t), batch); err != nil {
		t.Fatalf("write: %v", err)
	}
	keys, err := store.ListBatches(testContext(t), batchTime.Truncate(time.Hour))
	if err != nil || len(keys) != 1 || keys[0] != "raw/2026/01/02/03/2-10.ndjson.gz" {
		t.Fatalf("keys = %v, error = %v", keys, err)
	}
	records, err := store.ReadBatch(testContext(t), keys[0])
	if err != nil || len(records) != 3 {
		t.Fatalf("records = %d, error = %v", len(records), err)
	}
	for index, record := range records {
		want := batch.Records[index]
		if record.Offset != want.Offset || string(record.Key) != string(want.Key) || !record.ReceivedAt.Equal(want.ReceivedAt) || record.Headers["traceparent"] != "00-abc" {
			t.Fatalf("record %d = %+v, want %+v", index, record, want)
		}
	}
}

func TestStore_ListBatches_Paginates(t *testing.T) {
	store := openArchiveStore(t, provisionBucket(t))
	ctx := testContext(t)
	for offset := range 1005 {
		if err := store.WriteBatch(ctx, buildBatch(0, int64(offset), 1)); err != nil {
			t.Fatalf("write %d: %v", offset, err)
		}
	}
	keys, err := store.ListBatches(ctx, batchTime)
	if err != nil || len(keys) != 1005 {
		t.Fatalf("keys = %d, error = %v", len(keys), err)
	}
	for index := 1; index < len(keys); index++ {
		if keys[index-1] >= keys[index] {
			t.Fatalf("keys out of order at %d: %q >= %q", index, keys[index-1], keys[index])
		}
	}
}

func TestStore_WriteBatch_Overwrite(t *testing.T) {
	store := openArchiveStore(t, provisionBucket(t))
	batch := buildBatch(1, 7, 2)
	for range 2 {
		if err := store.WriteBatch(testContext(t), batch); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if keys, err := store.ListBatches(testContext(t), batchTime); err != nil || len(keys) != 1 {
		t.Fatalf("keys = %v, error = %v", keys, err)
	}
}

func TestStore_ReadBatch_Missing(t *testing.T) {
	store := openArchiveStore(t, provisionBucket(t))
	if _, err := store.ReadBatch(testContext(t), "raw/2026/01/02/03/9-9.ndjson.gz"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("error = %v", err)
	}
}

func TestStore_ReadBatch_Corrupted(t *testing.T) {
	bucket := provisionBucket(t)
	store := openArchiveStore(t, bucket)
	key := "raw/2026/01/02/03/0-0.ndjson.gz"
	_, err := store.client.PutObject(testContext(t), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader("plain text")})
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := store.ReadBatch(testContext(t), key); !errors.Is(err, archiving.ErrCorruptedObject) {
		t.Fatalf("error = %v", err)
	}
}

func TestStore_Open_MissingBucket(t *testing.T) {
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(secretsFolder, "secrets", "minio", "credentials"))
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "config"))
	store, _ := NewStore(StoreSettings{EndpointURL: testEndpoint, Bucket: uniqueBucket(t), Region: "us-east-1", TLS: loadTLS(t)})
	if err := store.Open(testContext(t)); err == nil {
		t.Fatal("open succeeded on a missing bucket")
	}
}

func TestStore_Unavailable(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "offline")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "offline")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	var unavailable *resilience.UnavailableError
	offline, _ := NewStore(StoreSettings{EndpointURL: "https://localhost:1", Bucket: "radar-archive", Region: "us-east-1", TLS: loadTLS(t)})
	shortContext, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	if err := offline.Open(shortContext); !errors.As(err, &unavailable) {
		t.Fatalf("open error = %v", err)
	}
	if err := offline.WriteBatch(shortContext, buildBatch(0, 0, 1)); !errors.As(err, &unavailable) {
		t.Fatalf("write error = %v", err)
	}
	if _, err := offline.ListBatches(shortContext, batchTime); !errors.As(err, &unavailable) {
		t.Fatalf("list error = %v", err)
	}
	if _, err := offline.ReadBatch(shortContext, "raw/2026/01/02/03/0-0.ndjson.gz"); !errors.As(err, &unavailable) {
		t.Fatalf("read error = %v", err)
	}
	if err := offline.WriteBatch(shortContext, archiving.ObjectBatch{Records: []archiving.ArchivedRecord{{ReceivedAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}}}); err == nil {
		t.Fatal("unencodable batch was written")
	}
}

func TestObjectProvisioner_ProvisionObjects_Idempotent(t *testing.T) {
	bucket := provisionBucket(t)
	provisioner, err := NewObjectProvisioner(provisionerSettings(t, bucket))
	if err != nil {
		t.Fatalf("provisioner: %v", err)
	}
	if err := provisioner.ProvisionObjects(testContext(t)); err != nil {
		t.Fatalf("second provision: %v", err)
	}
	store := openArchiveStore(t, bucket)
	_, err = store.client.PutObject(testContext(t), &s3.PutObjectInput{Bucket: aws.String(uniqueBucket(t)), Key: aws.String("x"), Body: strings.NewReader("x")})
	var apiError smithy.APIError
	if !errors.As(err, &apiError) || apiError.ErrorCode() != "AccessDenied" {
		t.Fatalf("error = %v", err)
	}
}
