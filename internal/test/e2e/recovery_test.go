//go:build integration

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

const (
	archiveBound    = 50 * time.Second
	failingRecords  = 8
	deadLetterBound = 2 * time.Minute
)

func replayWindow() []string {
	now := clock.NewClock().Now().UTC()
	return []string{"--from", now.Add(-time.Hour).Format(time.RFC3339), "--to", now.Add(time.Hour).Format(time.RFC3339)}
}

func pushPosts(stack *Stack, author, term string, count int) {
	for index := range count {
		stack.Jetstream.PushPost(author, fmt.Sprintf("%s number %d", term, index))
	}
}

func TestE2E_ArchiveReplay(t *testing.T) {
	options := StackOptions{Sources: "bluesky", Settings: map[string]map[string]string{"radar-archive": {"RADAR_ARCHIVE_MAX_RECORDS": "100", "RADAR_ARCHIVE_FLUSH_INTERVAL": "5s"}}}
	stack := newStack(t, options)
	tenant := stack.NewTenant(t)
	term, sentinel := uniqueTerm(stack, "archive"), uniqueTerm(stack, "replayed")
	tenant.CreateWatch(t, term)
	tenant.CreateWatch(t, sentinel)
	pause(testContext(t), matchPropagation)
	pushPosts(stack, "archiveauthor", term, 20)
	tenant.AwaitSignals(t, url.Values{"q": {term}, "limit": {"100"}}, 20, pipelineBound)
	eventually(t, archiveBound, "no archive object written", func() bool { return countObjects(t, stack.bucketName()) > 0 })
	stack.RunCommand(t, options, "radar-archive", append([]string{"replay"}, replayWindow()...)...)
	stack.Jetstream.PushPost("archiveauthor", "after replay "+sentinel)
	tenant.AwaitSignals(t, url.Values{"q": {sentinel}}, 1, pipelineBound)
	if stored := tenant.SearchSignals(t, url.Values{"q": {term}, "limit": {"100"}}); len(stored) != 20 {
		t.Fatalf("replay changed the signal count to %d, want 20", len(stored))
	}
}

func countObjects(t *testing.T, bucket string) int {
	t.Helper()
	listed, err := newObjectClient().ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	if err != nil {
		return 0
	}
	return int(aws.ToInt32(listed.KeyCount))
}

func TestE2E_DeadLetterReplay(t *testing.T) {
	options := StackOptions{Sources: "bluesky", Settings: map[string]map[string]string{"radar-enrich": {"RADAR_CLASSIFIER_ATTEMPTS": "5"}}}
	stack := newStack(t, options)
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, "dead")
	tenant.CreateWatch(t, term)
	stack.Classifier.RefuseTerm(term)
	pause(testContext(t), matchPropagation)
	pushPosts(stack, "deadauthor", term, failingRecords)
	letters := awaitDeadLetters(t, stack, failingRecords)
	for _, letter := range letters {
		if attempts := readHeader(letter, "attempts"); attempts != "5" {
			t.Errorf("dead letter attempts = %q, want 5", attempts)
		}
	}
	stack.Classifier.RefuseTerm("")
	stack.RunCommand(t, options, "radar-enrich", append([]string{"replay-dlq"}, replayWindow()...)...)
	tenant.AwaitSignals(t, url.Values{"q": {term}}, failingRecords, deadLetterBound)
}

func readHeader(record *kgo.Record, key string) string {
	for _, header := range record.Headers {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

func awaitDeadLetters(t *testing.T, stack *Stack, count int) []*kgo.Record {
	t.Helper()
	client := newAdminClient(t, kgo.ConsumeTopics(stack.topicPrefix()+"signals.matched.dlq"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(context.Background(), deadLetterBound)
	defer cancel()
	var letters []*kgo.Record
	for len(letters) < count {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%d dead letters within %s, want %d", len(letters), deadLetterBound, count)
		}
		letters = append(letters, fetches.Records()...)
	}
	return letters
}

func newAdminClient(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	return newKafkaClient(t, "radar_admin", suite.secrets["RADAR_KAFKA_RADAR_ADMIN_PASSWORD"], options...)
}

func newKafkaClient(t *testing.T, user, password string, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	mechanism := scram.Auth{User: user, Pass: password}.AsSha512Mechanism()
	base := []kgo.Opt{kgo.SeedBrokers("kafka:9093"), kgo.DialTLSConfig(suite.certificates.clientConfig()), kgo.SASL(mechanism), kgo.RequestRetries(1)}
	client, err := kgo.NewClient(append(base, options...)...)
	if err != nil {
		t.Fatalf("kafka client for %s: %v", user, err)
	}
	t.Cleanup(client.Close)
	return client
}

func executableSecrets(t *testing.T, name string) map[string]string {
	t.Helper()
	secrets, err := readEnvironmentFile(filepath.Join(suite.root, "env", "secrets", "env", name+".env"))
	if err != nil {
		t.Fatalf("secrets of %s: %v", name, err)
	}
	return secrets
}

func TestE2E_LeastPrivilege(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	index, ingest := executableSecrets(t, "radar-index"), executableSecrets(t, "radar-ingest")
	t.Run("index cannot produce raw signals", func(t *testing.T) {
		client := newKafkaClient(t, index["RADAR_KAFKA_USERNAME"], index["RADAR_KAFKA_PASSWORD"])
		err := client.ProduceSync(testContext(t), &kgo.Record{Topic: stack.topicPrefix() + "signals.raw", Value: []byte("{}")}).FirstErr()
		if !errors.Is(err, kerr.TopicAuthorizationFailed) {
			t.Fatalf("produce as radar_index: %v, want TOPIC_AUTHORIZATION_FAILED", err)
		}
	})
	t.Run("index cannot read the catalog", func(t *testing.T) {
		connection := connectRole(t, stack, "radar_index", index["RADAR_DATABASE_PASSWORD"], "verify-full")
		_, err := connection.Exec(testContext(t), "SELECT 1 FROM catalog.watch LIMIT 1")
		var failure *pgconn.PgError
		if !errors.As(err, &failure) || failure.Code != "42501" {
			t.Fatalf("select catalog.watch as radar_index: %v, want 42501", err)
		}
	})
	t.Run("ingest cannot write rate keys", func(t *testing.T) {
		client := redis.NewClient(&redis.Options{Addr: "redis:6379", Username: ingest["RADAR_REDIS_USERNAME"], Password: ingest["RADAR_REDIS_PASSWORD"], TLSConfig: suite.certificates.clientConfig()})
		defer client.Close()
		if err := client.Set(testContext(t), "radar:rate:x", "1", time.Minute).Err(); err == nil || !isNoPermission(err) {
			t.Fatalf("set radar:rate:x as radar_ingest: %v, want NOPERM", err)
		}
	})
	t.Run("plain text connections are refused", func(t *testing.T) {
		assertPlainTextRefused(t, stack, index, ingest)
	})
}

func isNoPermission(err error) bool {
	return strings.HasPrefix(err.Error(), "NOPERM")
}

func connectRole(t *testing.T, stack *Stack, role, password, mode string) *pgx.Conn {
	t.Helper()
	connection, err := openRole(t, stack, role, password, mode)
	if err != nil {
		t.Fatalf("connect as %s: %v", role, err)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	return connection
}

func openRole(t *testing.T, stack *Stack, role, password, mode string) (*pgx.Conn, error) {
	t.Helper()
	settings, err := pgx.ParseConfig("postgres://" + role + "@postgres:5432/" + stack.databaseName() + "?sslmode=" + mode)
	if err != nil {
		return nil, err
	}
	settings.Password = password
	if settings.TLSConfig != nil {
		settings.TLSConfig = suite.certificates.clientConfig()
		settings.TLSConfig.ServerName = "postgres"
	}
	return pgx.ConnectConfig(testContext(t), settings)
}

func assertPlainTextRefused(t *testing.T, stack *Stack, index, ingest map[string]string) {
	t.Helper()
	if connection, err := openRole(t, stack, "radar_index", index["RADAR_DATABASE_PASSWORD"], "disable"); err == nil {
		_ = connection.Close(context.Background())
		t.Error("postgres accepted sslmode=disable")
	}
	plain := redis.NewClient(&redis.Options{Addr: "redis:6379", Username: ingest["RADAR_REDIS_USERNAME"], Password: ingest["RADAR_REDIS_PASSWORD"], MaxRetries: -1})
	defer plain.Close()
	if err := plain.Ping(testContext(t)).Err(); err == nil {
		t.Error("redis accepted a plain redis:// connection")
	}
	mechanism := scram.Auth{User: index["RADAR_KAFKA_USERNAME"], Pass: index["RADAR_KAFKA_PASSWORD"]}.AsSha512Mechanism()
	client, err := kgo.NewClient(kgo.SeedBrokers("kafka:9093"), kgo.SASL(mechanism), kgo.RequestRetries(0))
	if err != nil {
		t.Fatalf("kafka client: %v", err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err == nil {
		t.Error("kafka accepted a client without TLS")
	}
}
