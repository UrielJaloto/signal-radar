package outbox

import "time"

type OutboxEvent struct {
	ID          int64
	Topic       string
	Key         string
	IsTombstone bool
	Watch       WatchEvent
	Rule        RuleEvent
}

type WatchEvent struct {
	TenantID  string
	WatchID   string
	Name      string
	Query     string
	Sources   []string
	Languages []string
	IsEnabled bool
	ChangedAt time.Time
}

type RuleFilters struct {
	IsJobPostingOnly bool
	Sentiment        string
	Topic            string
}

type RuleEvent struct {
	TenantID         string
	RuleID           string
	WatchID          string
	Kind             string
	Destination      string
	Filters          RuleFilters
	IsEnabled        bool
	SecretCiphertext []byte
	ChangedAt        time.Time
}
