package alerting

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

type RuleKey struct {
	TenantID string
	RuleID   string
}

type RuleChange struct {
	TenantID    string
	RuleID      string
	WatchID     string
	Kind        string
	Destination string
	Filters     alert.Filters
	IsEnabled   bool
	IsDeleted   bool
	Secret      string
	ChangedAt   time.Time
}

type RawSignal struct {
	Source       string
	ExternalID   string
	Fingerprint  string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	Times        SignalTimes
	Attributes   map[string]string
	Kind         string
}

type SignalTimes = struct {
	PublishedAt time.Time
	ReceivedAt  time.Time
}

type Classification struct {
	Topics       []string
	Sentiment    string
	IsJobPosting bool
	Summary      string
	Language     string
}

type EnrichedSignal struct {
	TenantID       string
	WatchIDs       []string
	Signal         RawSignal
	MatchedAt      time.Time
	Classification Classification
}

type Spike struct {
	TenantID        string
	WatchID         string
	Hour            time.Time
	RecentCount     int64
	BaselineAverage float64
	DetectedAt      time.Time
}

type ClaimRequest struct {
	Now   time.Time
	Limit int
	Lease time.Duration
}

type DueDelivery struct {
	Delivery alert.Delivery
}

type WebhookRequest struct {
	DeliveryID  string
	Destination string
	Secret      string
	Payload     []byte
}

type RuleFailure struct {
	TenantID string
	RuleID   string
}

type classificationPayload struct {
	Topics       []string `json:"topics"`
	Sentiment    string   `json:"sentiment"`
	IsJobPosting bool     `json:"is_job_posting"`
	Language     string   `json:"language"`
}

type matchPayload struct {
	RuleID         string                `json:"rule_id"`
	WatchID        string                `json:"watch_id"`
	Summary        string                `json:"summary"`
	URL            string                `json:"url"`
	Classification classificationPayload `json:"classification"`
	CreatedAt      time.Time             `json:"created_at"`
}

type spikePayload struct {
	RuleID          string    `json:"rule_id"`
	WatchID         string    `json:"watch_id"`
	Hour            time.Time `json:"hour"`
	RecentCount     int64     `json:"recent_count"`
	BaselineAverage float64   `json:"baseline_average"`
	CreatedAt       time.Time `json:"created_at"`
}

func toRuleInput(change RuleChange) alert.RuleInput {
	return alert.RuleInput{
		ID: change.RuleID, TenantID: change.TenantID, WatchID: change.WatchID, Kind: change.Kind,
		Destination: change.Destination, Filters: change.Filters, Secret: change.Secret,
		IsEnabled: change.IsEnabled, CreatedAt: change.ChangedAt,
	}
}

func toClassificationInput(classification Classification) signal.ClassificationInput {
	return signal.ClassificationInput{
		Topics: classification.Topics, Sentiment: classification.Sentiment, IsJobPosting: classification.IsJobPosting,
		Summary: classification.Summary, Language: classification.Language,
	}
}

func buildMatchPayload(rule alert.Rule, record EnrichedSignal, createdAt time.Time) matchPayload {
	classification := record.Classification
	return matchPayload{
		RuleID: rule.ID(), WatchID: rule.WatchID(), Summary: classification.Summary, URL: record.Signal.URL,
		Classification: classificationPayload{
			Topics: classification.Topics, Sentiment: classification.Sentiment,
			IsJobPosting: classification.IsJobPosting, Language: classification.Language,
		},
		CreatedAt: createdAt,
	}
}

func buildSpikePayload(rule alert.Rule, spike Spike, createdAt time.Time) spikePayload {
	return spikePayload{
		RuleID: rule.ID(), WatchID: spike.WatchID, Hour: spike.Hour, RecentCount: spike.RecentCount,
		BaselineAverage: spike.BaselineAverage, CreatedAt: createdAt,
	}
}

func (s Spike) buildFingerprint() string {
	return "spike:" + s.WatchID + ":" + s.Hour.UTC().Format("2006010215")
}
