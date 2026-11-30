//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"html"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

var (
	runKeyPatterns = []string{"radar:cursor:*", "radar:feed-seen:*", "radar:trend*"}
	loginForm      = regexp.MustCompile(`id="kc-form-login"[^>]*action="([^"]+)"`)
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func connectOwner(t *testing.T) *pgx.Conn {
	t.Helper()
	settings, err := pgx.ParseConfig("postgres://postgres@postgres:5432/radar?sslmode=verify-full")
	if err != nil {
		t.Fatalf("postgres settings: %v", err)
	}
	settings.Password = suite.secrets["RADAR_POSTGRES_OWNER_PASSWORD"]
	settings.TLSConfig = suite.certificates.clientConfig()
	settings.TLSConfig.ServerName = "postgres"
	connection, err := pgx.ConnectConfig(testContext(t), settings)
	if err != nil {
		t.Fatalf("postgres is down, run %s: %v", composeCommand, err)
	}
	return connection
}

func createDatabase(t *testing.T, name string) {
	t.Helper()
	owner := connectOwner(t)
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := owner.Exec(testContext(t), "CREATE DATABASE "+identifier+" OWNER radar_provision"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = owner.Exec(context.Background(), "DROP DATABASE "+identifier+" WITH (FORCE)")
		_ = owner.Close(context.Background())
	})
}

func clearRedisKeys(t *testing.T) {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: "redis:6379", Username: "radar_admin", Password: suite.secrets["RADAR_REDIS_ADMIN_PASSWORD"], TLSConfig: suite.certificates.clientConfig(),
	})
	defer client.Close()
	ctx := testContext(t)
	for _, pattern := range runKeyPatterns {
		keys, err := client.Keys(ctx, pattern).Result()
		if err != nil {
			t.Fatalf("redis is down, run %s: %v", composeCommand, err)
		}
		if len(keys) > 0 {
			client.Del(ctx, keys...)
		}
	}
}

func newKafkaAdmin(t *testing.T) *kadm.Client {
	t.Helper()
	mechanism := scram.Auth{User: "radar_admin", Pass: suite.secrets["RADAR_KAFKA_RADAR_ADMIN_PASSWORD"]}.AsSha512Mechanism()
	client, err := kgo.NewClient(kgo.SeedBrokers("kafka:9093"), kgo.DialTLSConfig(suite.certificates.clientConfig()), kgo.SASL(mechanism))
	if err != nil {
		t.Fatalf("kafka client: %v", err)
	}
	t.Cleanup(client.Close)
	return kadm.NewClient(client)
}

func listTopics(t *testing.T, prefix string) []string {
	t.Helper()
	topics, err := newKafkaAdmin(t).ListTopics(context.Background())
	if err != nil {
		t.Fatalf("kafka is down, run %s: %v", composeCommand, err)
	}
	var names []string
	for _, name := range topics.Names() {
		if prefix != "" && strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	return names
}

func deleteRunResources(t *testing.T, stack *Stack) {
	t.Helper()
	if topics := listTopics(t, stack.topicPrefix()); len(topics) > 0 {
		_, _ = newKafkaAdmin(t).DeleteTopics(context.Background(), topics...)
	}
	deleteBucket(t, stack.bucketName())
}

func newObjectClient() *s3.Client {
	return s3.New(s3.Options{
		Region: "us-east-1", BaseEndpoint: aws.String("https://minio:9000"), UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider(suite.secrets["RADAR_MINIO_ROOT_USER"], suite.secrets["RADAR_MINIO_ROOT_PASSWORD"], ""),
		HTTPClient:  &http.Client{Transport: &http.Transport{TLSClientConfig: suite.certificates.clientConfig()}},
	})
}

func deleteBucket(t *testing.T, bucket string) {
	t.Helper()
	client, ctx := newObjectClient(), context.Background()
	listed, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	if err != nil {
		return
	}
	var objects []types.ObjectIdentifier
	for _, object := range listed.Contents {
		objects = append(objects, types.ObjectIdentifier{Key: object.Key})
	}
	if len(objects) > 0 {
		_, _ = client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), Delete: &types.Delete{Objects: objects}})
	}
	_, _ = client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
}

func keycloakClient() *http.Client {
	return &http.Client{Transport: &http.Transport{TLSClientConfig: suite.certificates.clientConfig()}, Timeout: 15 * time.Second}
}

func readAdminToken(t *testing.T) string {
	t.Helper()
	form := url.Values{"grant_type": {"password"}, "client_id": {"admin-cli"}, "username": {suite.secrets["RADAR_KEYCLOAK_ADMIN_USERNAME"]}, "password": {suite.secrets["RADAR_KEYCLOAK_ADMIN_PASSWORD"]}}
	response, err := keycloakClient().PostForm(keycloakURL+"/realms/master/protocol/openid-connect/token", form)
	if err != nil {
		t.Fatalf("keycloak is down, run %s: %v", composeCommand, err)
	}
	defer response.Body.Close()
	var token struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(response.Body).Decode(&token); err != nil || token.AccessToken == "" {
		t.Fatalf("keycloak admin token: status %d, %v", response.StatusCode, err)
	}
	return token.AccessToken
}

func createKeycloakUser(t *testing.T, email, password string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"username": email, "email": email, "enabled": true, "emailVerified": true, "firstName": "E2E", "lastName": "User",
		"credentials": []map[string]any{{"type": "password", "value": password, "temporary": false}},
	})
	request, _ := http.NewRequest(http.MethodPost, keycloakURL+"/admin/realms/radar/users", strings.NewReader(string(body)))
	request.Header.Set("Authorization", "Bearer "+readAdminToken(t))
	request.Header.Set("Content-Type", "application/json")
	response, err := keycloakClient().Do(request)
	if err != nil || response.StatusCode != http.StatusCreated {
		t.Fatalf("create keycloak user: %v %v", err, response)
	}
	location := response.Header.Get("Location")
	_ = response.Body.Close()
	t.Cleanup(func() {
		removal, _ := http.NewRequest(http.MethodDelete, location, nil)
		removal.Header.Set("Authorization", "Bearer "+readAdminToken(t))
		if response, err := keycloakClient().Do(removal); err == nil {
			_ = response.Body.Close()
		}
	})
}

func loginThroughKeycloak(t *testing.T, jar http.CookieJar, email, password string) *http.Client {
	t.Helper()
	client := &http.Client{Jar: jar, Transport: &http.Transport{TLSClientConfig: suite.certificates.clientConfig()}, Timeout: 15 * time.Second}
	page, err := client.Get(publicURL + "/auth/login")
	if err != nil {
		t.Fatalf("login page: %v", err)
	}
	content := readBody(t, page)
	match := loginForm.FindStringSubmatch(content)
	if match == nil {
		t.Fatalf("keycloak login form missing: %d %s", page.StatusCode, content)
	}
	response, err := client.PostForm(html.UnescapeString(match[1]), url.Values{"username": {email}, "password": {password}, "credentialId": {""}})
	if err != nil || response.StatusCode != http.StatusOK || response.Request.URL.Host != "localhost:8080" {
		t.Fatalf("login: %v %v", err, response)
	}
	_ = response.Body.Close()
	return client
}

func readBody(t *testing.T, response *http.Response) string {
	t.Helper()
	defer response.Body.Close()
	var builder strings.Builder
	buffer := make([]byte, 32<<10)
	for {
		read, err := response.Body.Read(buffer)
		builder.Write(buffer[:read])
		if err != nil {
			return builder.String()
		}
	}
}
