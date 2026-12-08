package insight

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

type SignalFilters struct {
	WatchID          string
	Source           string
	Topic            string
	Sentiment        string
	IsJobPostingOnly bool
	Status           string
}

type ExportInput struct {
	WatchID string
	Since   string
}

type ExportResult struct {
	Signals    []SignalView
	NextCursor string
}

type SearchInput struct {
	Query   string
	Filters SignalFilters
	From    time.Time
	To      time.Time
	Cursor  string
	Limit   int
}

type SummaryInput struct {
	WatchID string
	From    time.Time
	To      time.Time
}

type TrendInput struct {
	WatchID string
	Window  string
}

type DeliveryListInput struct {
	RuleID string
	Cursor string
	Limit  int
}

type SearchRequest struct {
	TenantID    string
	Query       watch.Query
	Filters     SignalFilters
	From        time.Time
	To          time.Time
	Cursor      page.Cursor
	Limit       page.Limit
	IsAscending bool
}

type SummaryRequest struct {
	TenantID string
	WatchID  string
	From     time.Time
	To       time.Time
}

type TrendRequest struct {
	TenantID string
	WatchID  string
	Window   string
}

type DeliveryRequest struct {
	TenantID string
	RuleID   string
	Cursor   page.Cursor
	Limit    page.Limit
}

type SignalView struct {
	ID       string
	Source   string
	URL      string
	Text     string
	Language string
	SignalClassification
	PublishedAt time.Time
	Status      string
	SignalOrigins
	Attributes map[string]string
}

type SignalClassification struct {
	Sentiment    string
	Topics       []string
	IsJobPosting bool
}

type SignalOrigins struct {
	URLs    []string
	Sources []string
}

type StatusInput struct {
	Fingerprint string
	Status      string
}

type StatusRequest struct {
	TenantID    string
	Fingerprint string
	Status      string
}

type SearchResult struct {
	Signals    []SignalView
	NextCursor page.Cursor
}

type SearchPage struct {
	Signals    []SignalView
	NextCursor string
}

type TopicCount struct {
	Topic string
	Count int64
}

type SummaryResult struct {
	BySource    map[string]int64
	BySentiment map[string]int64
	TopTopics   []TopicCount
}

type PointOutput struct {
	Start time.Time
	Count int64
}

type DeliveryView struct {
	ID          string
	Status      string
	Attempts    int
	LastError   string
	CreatedAt   time.Time
	DeliveredAt time.Time
}

type DeliveryPage struct {
	Deliveries []DeliveryView
	NextCursor page.Cursor
}

type DeliveryListPage struct {
	Deliveries []DeliveryView
	NextCursor string
}

func toPointOutputs(points []trend.Point) []PointOutput {
	outputs := make([]PointOutput, 0, len(points))
	for _, point := range points {
		outputs = append(outputs, PointOutput{Start: point.Start, Count: point.Count})
	}
	return outputs
}
