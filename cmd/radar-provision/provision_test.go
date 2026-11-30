//go:build integration

package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
)

const (
	postgresHost = "localhost:15432"
	kafkaBroker  = "localhost:19093"
)

func readComposeValue(t *testing.T, key string) string {
	t.Helper()
	file, err := os.Open(filepath.Join("..", "..", "env", ".env"))
	if err != nil {
		t.Fatalf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %v", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if name, value, isPair := strings.Cut(scanner.Text(), "="); isPair && name == key {
			return value
		}
	}
	t.Fatalf("%s missing from env/.env", key)
	return ""
}

func certificatePath(t *testing.T, name string) string {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("..", "..", "env", "secrets", "tls", "radar-provision", name))
	if err != nil {
		t.Fatalf("path: %v", err)
	}
	return path
}

func createDatabase(t *testing.T) string {
	t.Helper()
	tlsConfig, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: certificatePath(t, "ca.crt")})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	settings, err := pgx.ParseConfig("postgres://postgres@" + postgresHost + "/radar?sslmode=verify-full")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	tlsConfig.ServerName = settings.Host
	settings.Password, settings.TLSConfig = readComposeValue(t, "RADAR_POSTGRES_OWNER_PASSWORD"), tlsConfig
	connection, err := pgx.ConnectConfig(context.Background(), settings)
	if err != nil {
		t.Fatalf("postgres is down, run docker compose -f env/compose.yaml up -d --wait postgres: %v", err)
	}
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	name := pgx.Identifier{"radar_test_" + hex.EncodeToString(suffix)}
	if _, err := connection.Exec(context.Background(), "CREATE DATABASE "+name.Sanitize()+" OWNER radar_provision"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		_, _ = connection.Exec(context.Background(), "DROP DATABASE "+name.Sanitize()+" WITH (FORCE)")
		_ = connection.Close(context.Background())
	})
	return name[0]
}

func deleteTopics(t *testing.T, prefix string) {
	t.Helper()
	tlsConfig, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: certificatePath(t, "ca.crt")})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	mechanism := scram.Auth{User: "radar_admin", Pass: readComposeValue(t, "RADAR_KAFKA_RADAR_ADMIN_PASSWORD")}.AsSha512Mechanism()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaBroker), kgo.DialTLSConfig(tlsConfig), kgo.SASL(mechanism))
	if err != nil {
		t.Fatalf("kafka client: %v", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	topics, err := admin.ListTopics(context.Background())
	if err != nil {
		t.Fatalf("list topics: %v", err)
	}
	var created []string
	for _, name := range topics.Names() {
		if strings.HasPrefix(name, prefix) {
			created = append(created, name)
		}
	}
	_, _ = admin.DeleteTopics(context.Background(), created...)
}

func TestMain_ProvisionIsIdempotent(t *testing.T) {
	database, binary := createDatabase(t), buildBinary(t)
	prefix := "test-" + strings.TrimPrefix(database, "radar_test_") + "."
	t.Cleanup(func() { deleteTopics(t, prefix) })
	environment := append(os.Environ(),
		"RADAR_TLS_CA_FILE="+certificatePath(t, "ca.crt"), "RADAR_TLS_CERT_FILE="+certificatePath(t, "tls.crt"), "RADAR_TLS_KEY_FILE="+certificatePath(t, "tls.key"),
		"RADAR_ADMIN_DATABASE_URL=postgres://radar_provision@"+postgresHost+"/"+database+"?sslmode=verify-full",
		"RADAR_ADMIN_DATABASE_PASSWORD="+readComposeValue(t, "RADAR_POSTGRES_RADAR_PROVISION_PASSWORD"),
		"RADAR_KAFKA_BROKERS="+kafkaBroker, "RADAR_KAFKA_USERNAME=radar_admin", "RADAR_KAFKA_PASSWORD="+readComposeValue(t, "RADAR_KAFKA_RADAR_ADMIN_PASSWORD"),
		"RADAR_TOPIC_PREFIX="+prefix,
	)
	for run := 1; run <= 2; run++ {
		command := exec.Command(binary)
		command.Env = environment
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("run %d: %v\n%s", run, err, output)
		}
	}
}
