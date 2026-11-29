package provisioning

import (
	"context"
	"fmt"
)

type SchemaMigrator interface {
	Migrate(ctx context.Context) ([]string, error)
}

type TopicProvisioner interface {
	ProvisionTopics(ctx context.Context) error
}

type ObjectProvisioner interface {
	ProvisionObjects(ctx context.Context) error
}

type Service struct {
	migrator SchemaMigrator
	topics   TopicProvisioner
	objects  ObjectProvisioner
}

func NewService(migrator SchemaMigrator, topics TopicProvisioner, objects ObjectProvisioner) *Service {
	return &Service{migrator: migrator, topics: topics, objects: objects}
}

func (s *Service) Run(ctx context.Context) error {
	if _, err := s.migrator.Migrate(ctx); err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	if err := s.topics.ProvisionTopics(ctx); err != nil {
		return fmt.Errorf("topics: %w", err)
	}
	if err := s.objects.ProvisionObjects(ctx); err != nil {
		return fmt.Errorf("objects: %w", err)
	}
	return nil
}
