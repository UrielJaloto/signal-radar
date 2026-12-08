package discovery

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

type Catalog interface {
	IsKnown(key string) bool
	FindTarget(key string) (target.Target, bool)
	ListTargets() []target.Target
}

type TargetPublisher interface {
	PublishTargets(ctx context.Context, targets []target.Target) error
}

type Lease interface {
	TryAcquire(ctx context.Context) (bool, error)
}

type Prober interface {
	Probe(ctx context.Context, candidate target.Target) (ProbeOutcome, error)
}

type Clock interface {
	Now() time.Time
}

type Settings struct {
	ProbeRate     int
	MaximumActive int
}

type Dependencies struct {
	Catalog   Catalog
	Publisher TargetPublisher
	Lease     Lease
	Prober    Prober
	Clock     Clock
}

type Service struct {
	settings     Settings
	dependencies Dependencies
	healthMutex  sync.Mutex
	tracked      map[string]target.Target
}

func NewService(settings Settings, dependencies Dependencies) *Service {
	return &Service{settings: settings, dependencies: dependencies, tracked: map[string]target.Target{}}
}

func (s *Service) ExtractCandidates(ctx context.Context, batch []Mention) error {
	candidates := map[string]target.Target{}
	for _, mention := range batch {
		s.addUnknownTargets(candidates, mention.listTargets())
	}
	if len(candidates) == 0 {
		return nil
	}
	ordered := make([]target.Target, 0, len(candidates))
	for _, candidate := range candidates {
		ordered = append(ordered, candidate)
	}
	sortTargets(ordered)
	if err := s.dependencies.Publisher.PublishTargets(ctx, ordered); err != nil {
		return fmt.Errorf("publishing target candidates: %w", err)
	}
	return nil
}

func (s *Service) addUnknownTargets(candidates map[string]target.Target, found []target.Target) {
	for _, candidate := range found {
		if !s.dependencies.Catalog.IsKnown(candidate.Key()) {
			candidates[candidate.Key()] = candidate
		}
	}
}

func (m Mention) listTargets() []target.Target {
	found := target.ExtractTargetLinks(m.Text + "\n" + m.URL)
	slug := target.DeriveSlug(m.Organization)
	if slug == "" {
		return found
	}
	for _, format := range target.SlugFormats() {
		probed, err := target.NewTarget(format, slug, target.OriginProbed)
		if err == nil {
			found = append(found, probed)
		}
	}
	return found
}
