package postgres

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

type watchRecord struct {
	TenantID  string    `json:"tenant_id"`
	WatchID   string    `json:"watch_id"`
	Name      string    `json:"name"`
	Query     string    `json:"query"`
	Sources   []string  `json:"sources"`
	Languages []string  `json:"languages"`
	IsEnabled bool      `json:"is_enabled"`
	ChangedAt time.Time `json:"changed_at"`
}

type ruleFiltersRecord struct {
	IsJobPostingOnly bool   `json:"is_job_posting_only"`
	Sentiment        string `json:"sentiment"`
	Topic            string `json:"topic"`
}

type ruleRecord struct {
	TenantID         string            `json:"tenant_id"`
	RuleID           string            `json:"rule_id"`
	WatchID          string            `json:"watch_id"`
	Kind             string            `json:"kind"`
	Destination      string            `json:"destination"`
	Filters          ruleFiltersRecord `json:"filters"`
	IsEnabled        bool              `json:"is_enabled"`
	SecretCiphertext []byte            `json:"secret_ciphertext"`
	ChangedAt        time.Time         `json:"changed_at"`
}

func buildWatchRecord(change catalog.WatchChange) watchRecord {
	return watchRecord{
		TenantID: change.TenantID, WatchID: change.WatchID, Name: change.Watch.Name, Query: change.Watch.Query,
		Sources: change.Watch.Sources, Languages: change.Watch.Languages, IsEnabled: change.Watch.IsEnabled,
		ChangedAt: change.Watch.UpdatedAt,
	}
}

func buildRuleRecord(change rulebook.RuleChange, sealedSecret []byte) ruleRecord {
	filters := change.Rule.Filters
	return ruleRecord{
		TenantID: change.TenantID, RuleID: change.RuleID, WatchID: change.Rule.WatchID, Kind: change.Rule.Kind,
		Destination: change.Rule.Destination, IsEnabled: change.Rule.IsEnabled, SecretCiphertext: sealedSecret,
		Filters:   ruleFiltersRecord{IsJobPostingOnly: filters.IsJobPostingOnly, Sentiment: filters.Sentiment, Topic: filters.Topic},
		ChangedAt: change.Rule.UpdatedAt,
	}
}

func (r watchRecord) buildEvent() outbox.WatchEvent {
	return outbox.WatchEvent{
		TenantID: r.TenantID, WatchID: r.WatchID, Name: r.Name, Query: r.Query, Sources: r.Sources,
		Languages: r.Languages, IsEnabled: r.IsEnabled, ChangedAt: r.ChangedAt,
	}
}

func (r ruleRecord) buildEvent() outbox.RuleEvent {
	return outbox.RuleEvent{
		TenantID: r.TenantID, RuleID: r.RuleID, WatchID: r.WatchID, Kind: r.Kind, Destination: r.Destination,
		Filters:   outbox.RuleFilters{IsJobPostingOnly: r.Filters.IsJobPostingOnly, Sentiment: r.Filters.Sentiment, Topic: r.Filters.Topic},
		IsEnabled: r.IsEnabled, SecretCiphertext: r.SecretCiphertext, ChangedAt: r.ChangedAt,
	}
}
