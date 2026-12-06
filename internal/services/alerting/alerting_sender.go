package alerting

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
)

const (
	leaseSafetyFactor   = 2
	recentStatusesLimit = 50
	removedRuleReason   = "alert rule no longer available"
	removedRuleAttempts = 1
)

var ErrHostBusy = errors.New("webhook host busy")

func (s *Service) DeliverDue(ctx context.Context) (int, error) {
	limit := s.settings.DeliveryLimit
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	now := s.dependencies.Stamper.Now()
	lease := time.Duration(limit) * s.settings.WebhookTimeout * leaseSafetyFactor
	claimed, err := s.dependencies.Deliveries.ClaimDueDeliveries(ctx, ClaimRequest{Now: now, Limit: limit, Lease: lease})
	if err != nil {
		return 0, fmt.Errorf("claiming due deliveries: %w", err)
	}
	sendContext, cancel := context.WithDeadline(ctx, now.Add(lease))
	defer cancel()
	var failures []error
	for _, due := range claimed {
		if err := s.deliver(ctx, sendContext, due.Delivery); err != nil {
			failures = append(failures, err)
		}
	}
	return len(claimed), errors.Join(failures...)
}

func (s *Service) deliver(ctx, sendContext context.Context, delivery alert.Delivery) error {
	rule, isFound := s.dependencies.Rules.FindRule(RuleKey{TenantID: delivery.TenantID(), RuleID: delivery.RuleID()})
	if !isFound {
		return s.saveDeliveryOutcome(ctx, &delivery, func(at time.Time) error {
			return delivery.RecordFailure(removedRuleReason, at, removedRuleAttempts)
		})
	}
	sendError := s.dependencies.Sender.SendWebhook(sendContext, WebhookRequest{
		DeliveryID: delivery.ID(), Destination: rule.Destination().String(), Secret: rule.Secret(), Payload: delivery.Payload(),
	})
	return s.saveDeliveryOutcome(ctx, &delivery, func(at time.Time) error {
		return s.recordAttempt(&delivery, sendError, at)
	})
}

func (s *Service) recordAttempt(delivery *alert.Delivery, sendError error, at time.Time) error {
	if sendError == nil {
		return delivery.RecordSuccess(at)
	}
	if errors.Is(sendError, ErrHostBusy) {
		return delivery.ScheduleAttempt(at)
	}
	return delivery.RecordFailure(sendError.Error(), at, s.settings.MaximumAttempts)
}

func (s *Service) saveDeliveryOutcome(ctx context.Context, delivery *alert.Delivery, record func(at time.Time) error) error {
	if err := record(s.dependencies.Stamper.Now()); err != nil {
		return fmt.Errorf("recording delivery %s: %w", delivery.ID(), err)
	}
	if err := s.dependencies.Deliveries.SaveDelivery(ctx, *delivery); err != nil {
		return fmt.Errorf("saving delivery %s: %w", delivery.ID(), err)
	}
	return nil
}

func (s *Service) ReportFailingRules(ctx context.Context) (int, error) {
	reported := 0
	for _, rule := range s.dependencies.Rules.ListEnabledRules() {
		if err := ctx.Err(); err != nil {
			return reported, err
		}
		statuses, err := s.dependencies.Deliveries.ListRecentStatuses(ctx, rule.ID(), recentStatusesLimit)
		if err != nil {
			return reported, fmt.Errorf("listing recent statuses: %w", err)
		}
		if !alert.HasOnlyDeadDeliveries(statuses) {
			continue
		}
		if err := s.dependencies.Failures.PublishRuleFailure(ctx, RuleFailure{TenantID: rule.TenantID(), RuleID: rule.ID()}); err != nil {
			return reported, fmt.Errorf("publishing rule failure: %w", err)
		}
		s.dependencies.Rules.RemoveRule(RuleKey{TenantID: rule.TenantID(), RuleID: rule.ID()})
		reported++
	}
	return reported, nil
}
