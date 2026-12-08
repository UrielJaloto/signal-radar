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
	TenantID    string
	WatchIDs    []string
	Fingerprint string
	Status      string
	StoredOrigin
	StoredContent
	StoredClassification
	StoredTimes
}

type StoredOrigin struct {
	Source       string
	ExternalID   string
	SourceID     string
	URL          string
	URLs         []string
	Sources      []string
	AuthorHandle string
}

type StoredContent struct {
	Language   string
	Text       string
	FoldedText string
	ContentKey string
	Attributes map[string]string
}

type StoredClassification struct {
	Topics       []string
	Sentiment    string
	IsJobPosting bool
	Summary      string
}

type StoredTimes struct {
	PublishedAt  time.Time
	ReceivedAt   time.Time
	ClassifiedAt time.Time
}

type StoreReport struct {
	Inserted  int
	Withdrawn int
	Skipped   int
}

type Settings struct {
	ContentKeyStopWords []string
}

type StatusChange struct {
	TenantID    string
	Fingerprint string
	Status      string
}

type SignalFilters struct {
	WatchID          string
	Source           string
	Topic            string
	Sentiment        string
	IsJobPostingOnly bool
	Status           string
}

type SearchInput struct {
	TenantID    string
	Query       string
	Filters     SignalFilters
	From        time.Time
	To          time.Time
	Cursor      string
	Limit       int
	IsAscending bool
}

type SearchQuery struct {
	TenantID    string
	Query       watch.Query
	Filters     SignalFilters
	From        time.Time
	To          time.Time
	Cursor      page.Cursor
	Limit       page.Limit
	IsAscending bool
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
		Language: raw.Language, Text: raw.Text, PublishedAt: raw.Times.PublishedAt, ReceivedAt: raw.Times.ReceivedAt,
	}
}

func toClassificationInput(classification Classification) signal.ClassificationInput {
	return signal.ClassificationInput{
		Topics: classification.Topics, Sentiment: classification.Sentiment, IsJobPosting: classification.IsJobPosting,
		Summary: classification.Summary, Language: classification.Language,
	}
}

func (record EnrichedSignal) buildStoredSignal(classification signal.Classification, foldedText, contentKey string) StoredSignal {
	raw := record.Signal
	return StoredSignal{
		ContentKey: contentKey, Attributes: raw.Attributes, SourceID: signal.IdentifySource(raw.Source, raw.ExternalID),
		TenantID: record.TenantID, WatchIDs: record.WatchIDs, Fingerprint: raw.Fingerprint, Source: raw.Source,
		ExternalID: raw.ExternalID, URL: raw.URL, AuthorHandle: raw.AuthorHandle, Language: raw.Language, Text: raw.Text,
		FoldedText: foldedText, Topics: classification.Topics(), Sentiment: classification.Sentiment(),
		IsJobPosting: classification.IsJobPosting(), Summary: classification.Summary(),
		PublishedAt: raw.Times.PublishedAt, ReceivedAt: raw.Times.ReceivedAt, ClassifiedAt: record.Classification.ClassifiedAt,
	}
}
