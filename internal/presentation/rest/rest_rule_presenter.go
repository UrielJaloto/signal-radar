package rest

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

type ruleResponse struct {
	ID          string          `json:"id"`
	WatchID     string          `json:"watch_id"`
	Kind        string          `json:"kind"`
	Destination string          `json:"destination"`
	Filters     ruleFiltersBody `json:"filters"`
	IsEnabled   bool            `json:"is_enabled"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type createdRuleResponse struct {
	ruleResponse
	Secret string `json:"secret"`
}

func toRuleResponse(output rulebook.RuleOutput) ruleResponse {
	filters := ruleFiltersBody{IsJobPostingOnly: output.Filters.IsJobPostingOnly, Sentiment: output.Filters.Sentiment, Topic: output.Filters.Topic}
	return ruleResponse{
		ID: output.ID, WatchID: output.WatchID, Kind: output.Kind, Destination: output.Destination, Filters: filters,
		IsEnabled: output.IsEnabled, CreatedAt: output.CreatedAt, UpdatedAt: output.UpdatedAt,
	}
}
