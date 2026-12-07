package indexing

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

type RawSignal struct {
	Source       string
	ExternalID   string
	Fingerprint  string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	PublishedAt  time.Time
	ReceivedAt   time.Time
	Attributes   map[string]string
	Kind         string
}

type Classification struct {
	Topics       []string
	Sentiment    string
	IsJobPosting bool
	Summary      string
	Language     string
	Classifier   string
	ClassifiedAt time.Time
}

type EnrichedSignal struct {
	TenantID       string
	WatchIDs       []string
	Signal         RawSignal
	MatchedAt      time.Time
	Classification Classification
}

type StoredSignal struct {
	TenantID     string
	WatchIDs     []string
	Fingerprint  string
	Source       string
	ExternalID   string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	FoldedText   string
	Topics       []string
	Sentiment    string
	IsJobPosting bool
	Summary      string
	PublishedAt  time.Time
	ReceivedAt   time.Time
	ClassifiedAt time.Time
}

type StoreReport struct {
	Inserted int
	Skipped  int
}

type SignalFilters struct {
	WatchID          string
	Source           string
	Topic            string
	Sentiment        string
	IsJobPostingOnly bool
}

type SearchInput struct {
	TenantID string
	Query    string
	Filters  SignalFilters
	From     time.Time
	To       time.Time
	Cursor   string
	Limit    int
}

type SearchQuery struct {
	TenantID string
	Query    watch.Query
	Filters  SignalFilters
	From     time.Time
	To       time.Time
	Cursor   page.Cursor
	Limit    page.Limit
}

type SearchOutput struct {
	Signals    []StoredSignal
	NextCursor string
}

type SummaryInput struct {
	TenantID string
	WatchID  string
	From     time.Time
	To       time.Time
}

type SummaryQuery struct {
	TenantID string
	WatchID  string
	From     time.Time
	To       time.Time
}

type TopicCount struct {
	Topic string
	Count int64
}

type Summary struct {
	BySource    map[string]int64
	BySentiment map[string]int64
	TopTopics   []TopicCount
}

func toSignalInput(raw RawSignal) signal.SignalInput {
	return signal.SignalInput{
		Source: raw.Source, ExternalID: raw.ExternalID, URL: raw.URL, AuthorHandle: raw.AuthorHandle,
		Language: raw.Language, Text: raw.Text, PublishedAt: raw.PublishedAt, ReceivedAt: raw.ReceivedAt,
	}
}

func toClassificationInput(classification Classification) signal.ClassificationInput {
	return signal.ClassificationInput{
		Topics: classification.Topics, Sentiment: classification.Sentiment, IsJobPosting: classification.IsJobPosting,
		Summary: classification.Summary, Language: classification.Language,
	}
}

func (record EnrichedSignal) buildStoredSignal(classification signal.Classification, foldedText string) StoredSignal {
	raw := record.Signal
	return StoredSignal{
		TenantID: record.TenantID, WatchIDs: record.WatchIDs, Fingerprint: raw.Fingerprint, Source: raw.Source,
		ExternalID: raw.ExternalID, URL: raw.URL, AuthorHandle: raw.AuthorHandle, Language: raw.Language, Text: raw.Text,
		FoldedText: foldedText, Topics: classification.Topics(), Sentiment: classification.Sentiment(),
		IsJobPosting: classification.IsJobPosting(), Summary: classification.Summary(),
		PublishedAt: raw.PublishedAt, ReceivedAt: raw.ReceivedAt, ClassifiedAt: record.Classification.ClassifiedAt,
	}
}
