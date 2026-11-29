package consumer

import (
	"context"
	"fmt"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

type FailingRuleDisabler interface {
	DisableFailingRule(ctx context.Context, input rulebook.FailingRuleInput) error
}

type RuleFailureHandler struct {
	rules FailingRuleDisabler
	skips SkipRecorder
}

func NewRuleFailureHandler(rules FailingRuleDisabler, skips SkipRecorder) *RuleFailureHandler {
	return &RuleFailureHandler{rules: rules, skips: skips}
}

func (h *RuleFailureHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	failures := make([]error, len(records))
	for index, record := range records {
		failures[index] = h.disable(ctx, record)
	}
	return settleEach(records, failures, isPausing)
}

func (h *RuleFailureHandler) disable(ctx context.Context, record Record) error {
	message := &eventsv1.RuleFailure{}
	if err := decodeEvent(record, message); err != nil {
		h.skips.RecordSkipped(record.Topic, undecodableReason)
		return nil
	}
	return h.rules.DisableFailingRule(ctx, rulebook.FailingRuleInput{
		TenantID: message.GetTenantId(), RuleID: message.GetRuleId(), RequestID: fmt.Sprintf("%s-%d-%d", record.Topic, record.Partition, record.Offset),
	})
}
