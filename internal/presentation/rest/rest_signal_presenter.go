package rest

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

type signalResponse struct {
	ID           string            `json:"id"`
	Source       string            `json:"source"`
	URL          string            `json:"url"`
	Text         string            `json:"text"`
	Language     string            `json:"language"`
	Sentiment    string            `json:"sentiment"`
	Topics       []string          `json:"topics"`
	IsJobPosting bool              `json:"is_job_posting"`
	PublishedAt  time.Time         `json:"published_at"`
	Status       string            `json:"status"`
	URLs         []string          `json:"urls"`
	Sources      []string          `json:"sources"`
	Attributes   map[string]string `json:"attributes"`
}

type topicCountResponse struct {
	Topic string `json:"topic"`
	Count int64  `json:"count"`
}

type summaryResponse struct {
	BySource    map[string]int64     `json:"by_source"`
	BySentiment map[string]int64     `json:"by_sentiment"`
	TopTopics   []topicCountResponse `json:"top_topics"`
}

type pointResponse struct {
	Start time.Time `json:"start"`
	Count int64     `json:"count"`
}

type trendResponse struct {
	Window string          `json:"window"`
	Points []pointResponse `json:"points"`
}

type deliveryResponse struct {
	ID          string     `json:"id"`
	Status      string     `json:"status"`
	Attempts    int        `json:"attempts"`
	LastError   string     `json:"last_error,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
}

func toSignalResponse(view insight.SignalView) signalResponse {
	return signalResponse{
		ID: view.ID, Source: view.Source, URL: view.URL, Text: view.Text, Language: view.Language, Sentiment: view.Sentiment,
		Topics: ensureStrings(view.Topics), IsJobPosting: view.IsJobPosting, PublishedAt: view.PublishedAt,
		Status: view.Status, URLs: ensureStrings(view.URLs), Sources: ensureStrings(view.Sources), Attributes: ensureAttributes(view.Attributes),
	}
}

func ensureAttributes(attributes map[string]string) map[string]string {
	if attributes == nil {
		return map[string]string{}
	}
	return attributes
}

func toSummaryResponse(summary insight.SummaryResult) summaryResponse {
	topics := convertItems(summary.TopTopics, func(count insight.TopicCount) topicCountResponse {
		return topicCountResponse{Topic: count.Topic, Count: count.Count}
	})
	return summaryResponse{BySource: ensureCounts(summary.BySource), BySentiment: ensureCounts(summary.BySentiment), TopTopics: topics}
}

func ensureCounts(counts map[string]int64) map[string]int64 {
	if counts == nil {
		return map[string]int64{}
	}
	return counts
}

func toPointResponse(point insight.PointOutput) pointResponse {
	return pointResponse{Start: point.Start, Count: point.Count}
}

func toDeliveryResponse(view insight.DeliveryView) deliveryResponse {
	return deliveryResponse{
		ID: view.ID, Status: view.Status, Attempts: view.Attempts, LastError: view.LastError, CreatedAt: view.CreatedAt,
		DeliveredAt: formatOptionalTime(view.DeliveredAt),
	}
}
