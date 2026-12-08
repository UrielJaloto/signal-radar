package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/kafka"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/objectstore"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/postgres"
	"github.com/UrielJaloto/signal-radar/internal/presentation/cli"
	"github.com/UrielJaloto/signal-radar/internal/services/provisioning"
)

const (
	executable       = "radar-provision"
	exitFailure      = 1
	exitInvalidUsage = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	settings, err := config.LoadProvisionSettings(config.NewReader(os.LookupEnv))
	exitOnError(err, exitInvalidUsage)
	tlsConfig, err := mtls.BuildClientConfig(mtls.TLSFiles(settings.TLS))
	exitOnError(err, exitFailure)
	service := provisioning.NewService(buildMigrator(settings, tlsConfig), buildTopicProvisioner(settings, tlsConfig), buildObjectProvisioner(settings, tlsConfig))
	controller := cli.NewController(os.Stderr, cli.NewRunCommand(service))
	os.Exit(controller.Run(ctx, os.Args[1:]))
}

func buildMigrator(settings config.ProvisionSettings, tlsConfig *tls.Config) postgres.Migrator {
	database, err := postgres.NewDatabase(postgres.DatabaseSettings{
		URL: settings.AdminDatabase.URL, Password: settings.AdminDatabase.Password, TLS: tlsConfig,
		MaximumConnections: settings.AdminDatabase.MaximumConnections, StatementTimeout: settings.AdminDatabase.StatementTimeout,
		ConnectionLifetime: settings.AdminDatabase.ConnectionLifetime,
	})
	exitOnError(err, exitFailure)
	migrator, err := postgres.NewMigrator(database)
	exitOnError(err, exitFailure)
	return migrator
}

func buildTopicProvisioner(settings config.ProvisionSettings, tlsConfig *tls.Config) *kafka.Provisioner {
	connection, err := kafka.NewConnection(kafka.ConnectionSettings{
		Brokers: settings.Kafka.Brokers, ClientID: executable, Username: settings.Kafka.Username, Password: settings.Kafka.Password, MaximumBufferedRecords: settings.Kafka.MaximumBufferedRecords, ProducerLinger: settings.Kafka.ProducerLinger, Compression: settings.Kafka.Compression, ProducerConnections: settings.Kafka.ProducerConnections, TLS: tlsConfig,
	})
	exitOnError(err, exitFailure)
	topics := kafka.NewTopicNames(settings.Kafka.TopicPrefix)
	return kafka.NewProvisioner(connection, topics.BuildTopicSpecs(settings.MinimumInsyncReplicas), topics.BuildACLGrants())
}

func buildObjectProvisioner(settings config.ProvisionSettings, tlsConfig *tls.Config) *objectstore.ObjectProvisioner {
	provisioner, err := objectstore.NewObjectProvisioner(objectstore.ProvisionerSettings{
		EndpointURL: settings.MinIO.URL, Bucket: settings.ObjectStore.Bucket, Region: settings.ObjectStore.Region,
		RootUser: settings.MinIO.RootUser, RootPassword: settings.MinIO.RootPassword, ArchivePassword: settings.MinIO.ArchivePassword, TLS: tlsConfig,
	})
	exitOnError(err, exitFailure)
	return provisioner
}

func exitOnError(err error, code int) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(code)
	}
}
