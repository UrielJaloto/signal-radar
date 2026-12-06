package alerting

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

type DeliveryRepository interface {
	CreateDeliveries(ctx context.Context, deliveries []alert.Delivery) (int, error)
	ClaimDueDeliveries(ctx context.Context, request ClaimRequest) ([]DueDelivery, error)
	SaveDelivery(ctx context.Context, delivery alert.Delivery) error
	ListRecentStatuses(ctx context.Context, ruleID string, limit int) ([]string, error)
}

type WebhookSender interface {
	SendWebhook(ctx context.Context, request WebhookRequest) error
}

type RuleFailurePublisher interface {
	PublishRuleFailure(ctx context.Context, failure RuleFailure) error
}

type RuleStore interface {
	ApplyRules(upserts []alert.Rule, removals []RuleKey)
	ListRules(tenantID, watchID string) []alert.Rule
	FindRule(key RuleKey) (alert.Rule, bool)
	RemoveRule(key RuleKey)
	ListEnabledRules() []alert.Rule
}

type Stamper interface {
	GenerateID() string
	Now() time.Time
}

type Dependencies struct {
	Deliveries DeliveryRepository
	Sender     WebhookSender
	Failures   RuleFailurePublisher
	Rules      RuleStore
	Stamper    Stamper
}

type AlertingSettings struct {
	MaximumAttempts int
	WebhookTimeout  time.Duration
	DeliveryLimit   int
}

type Service struct {
	dependencies Dependencies
	settings     AlertingSettings
}

func NewService(dependencies Dependencies, settings AlertingSettings) *Service {
	return &Service{dependencies: dependencies, settings: settings}
}

func (s *Service) ApplyRuleChanges(changes []RuleChange) int {
	upserts := make([]alert.Rule, 0, len(changes))
	removals := make([]RuleKey, 0)
	skipped := 0
	for _, change := range keepLatestRuleChanges(changes) {
		if change.IsDeleted {
			removals = append(removals, RuleKey{TenantID: change.TenantID, RuleID: change.RuleID})
			continue
		}
		rule, err := alert.NewRule(toRuleInput(change))
		if err != nil {
			skipped++
			continue
		}
		upserts = append(upserts, rule)
	}
	s.dependencies.Rules.ApplyRules(upserts, removals)
	return skipped
}

func keepLatestRuleChanges(changes []RuleChange) []RuleChange {
	positions := make(map[RuleKey]int, len(changes))
	latest := make([]RuleChange, 0, len(changes))
	for _, change := range changes {
		key := RuleKey{TenantID: change.TenantID, RuleID: change.RuleID}
		if position, isSeen := positions[key]; isSeen {
			latest[position] = change
			continue
		}
		positions[key] = len(latest)
		latest = append(latest, change)
	}
	return latest
}

func (s *Service) EvaluateBatch(ctx context.Context, records []EnrichedSignal) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	deliveries := make([]alert.Delivery, 0)
	for _, record := range records {
		built, err := s.buildMatchDeliveries(record)
		if err != nil {
			return 0, err
		}
		deliveries = append(deliveries, built...)
	}
	return s.createDeliveries(ctx, deliveries)
}

func (s *Service) buildMatchDeliveries(record EnrichedSignal) ([]alert.Delivery, error) {
	classification, err := signal.NewClassification(toClassificationInput(record.Classification))
	if err != nil {
		return []alert.Delivery{}, nil
	}
	deliveries := make([]alert.Delivery, 0)
	for _, rule := range s.findMatchRules(record) {
		if !rule.CanDeliver(classification) {
			continue
		}
		delivery, err := s.newDelivery(rule, record.Signal.Fingerprint, buildMatchPayload(rule, record, s.dependencies.Stamper.Now()))
		if err != nil {
			return nil, err
		}
		deliveries = append(deliveries, delivery)
	}
	return deliveries, nil
}

func (s *Service) findMatchRules(record EnrichedSignal) []alert.Rule {
	found := make([]alert.Rule, 0)
	for _, watchID := range record.WatchIDs {
		found = appendNewRules(found, s.findEnabledRules(record.TenantID, watchID, alert.KindMatch))
	}
	return found
}

func (s *Service) findEnabledRules(tenantID, watchID, kind string) []alert.Rule {
	found := make([]alert.Rule, 0)
	for _, rule := range s.dependencies.Rules.ListRules(tenantID, watchID) {
		if rule.IsEnabled() && rule.Kind() == kind {
			found = append(found, rule)
		}
	}
	return found
}

func appendNewRules(found, candidates []alert.Rule) []alert.Rule {
	for _, candidate := range candidates {
		isKnown := slices.ContainsFunc(found, func(rule alert.Rule) bool { return rule.ID() == candidate.ID() })
		if !isKnown {
			found = append(found, candidate)
		}
	}
	return found
}

func (s *Service) EvaluateSpikes(ctx context.Context, spikes []Spike) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	deliveries := make([]alert.Delivery, 0)
	for _, spike := range spikes {
		built, err := s.buildSpikeDeliveries(spike)
		if err != nil {
			return 0, err
		}
		deliveries = append(deliveries, built...)
	}
	return s.createDeliveries(ctx, deliveries)
}

func (s *Service) newDelivery(rule alert.Rule, fingerprint string, body any) (alert.Delivery, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return alert.Delivery{}, fmt.Errorf("encoding webhook payload: %w", err)
	}
	return alert.NewDelivery(alert.DeliveryInput{
		ID: s.dependencies.Stamper.GenerateID(), RuleID: rule.ID(), TenantID: rule.TenantID(),
		Fingerprint: fingerprint, Payload: payload, CreatedAt: s.dependencies.Stamper.Now(),
	})
}

func (s *Service) createDeliveries(ctx context.Context, deliveries []alert.Delivery) (int, error) {
	if len(deliveries) == 0 {
		return 0, nil
	}
	created, err := s.dependencies.Deliveries.CreateDeliveries(ctx, deliveries)
	if err != nil {
		return 0, fmt.Errorf("creating deliveries: %w", err)
	}
	return created, nil
}

func (s *Service) buildSpikeDeliveries(spike Spike) ([]alert.Delivery, error) {
	deliveries := make([]alert.Delivery, 0)
	for _, rule := range s.findEnabledRules(spike.TenantID, spike.WatchID, alert.KindSpike) {
		delivery, err := s.newDelivery(rule, spike.buildFingerprint(), buildSpikePayload(rule, spike, s.dependencies.Stamper.Now()))
		if err != nil {
			return nil, err
		}
		deliveries = append(deliveries, delivery)
	}
	return deliveries, nil
}
