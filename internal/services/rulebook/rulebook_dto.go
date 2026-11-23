package rulebook

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

type CreateRuleInput struct {
	WatchID     string
	Kind        string
	Destination string
	Filters     alert.Filters
}

type UpdateRuleInput struct {
	ID          string
	Destination *string
	Filters     *alert.Filters
	IsEnabled   *bool
}

type FailingRuleInput struct {
	TenantID  string
	RuleID    string
	RequestID string
}

type PageInput struct {
	Cursor string
	Limit  int
}

type RuleOutput struct {
	ID          string
	WatchID     string
	Kind        string
	Destination string
	Filters     alert.Filters
	IsEnabled   bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type CreatedRule struct {
	Rule   RuleOutput
	Secret string
}

type RulePage struct {
	Rules      []RuleOutput
	NextCursor string
}

type RuleChange struct {
	TenantID  string
	RuleID    string
	IsDeleted bool
	Rule      RuleOutput
	Secret    string
}

func toRuleOutput(rule alert.Rule) RuleOutput {
	return RuleOutput{
		ID: rule.ID(), WatchID: rule.WatchID(), Kind: rule.Kind(), Destination: rule.Destination().String(),
		Filters: rule.Filters(), IsEnabled: rule.IsEnabled(), CreatedAt: rule.CreatedAt(), UpdatedAt: rule.UpdatedAt(),
	}
}

func toRulePage(rules []alert.Rule, next page.Cursor) RulePage {
	outputs := make([]RuleOutput, 0, len(rules))
	for _, rule := range rules {
		outputs = append(outputs, toRuleOutput(rule))
	}
	return RulePage{Rules: outputs, NextCursor: page.EncodeNext(next)}
}
