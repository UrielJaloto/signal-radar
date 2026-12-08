package enrichment

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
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

type TenantMatch struct {
	TenantID string
	WatchIDs []string
}

type MatchedSignal struct {
	Version   int
	Signal    RawSignal
	Matches   []TenantMatch
	MatchedAt time.Time
}

type ClassificationRequest struct {
	Language string
	Text     string
}

type ClassificationResponse struct {
	Topics       []string
	Sentiment    string
	IsJobPosting bool
	Summary      string
	Language     string
	Classifier   string
	ClassifiedAt time.Time
	Attempts     int
}

type Claim struct {
	IsCached       bool
	Classification ClassificationResponse
	LeaseToken     string
}

type EnrichedSignal struct {
	TenantID       string
	WatchIDs       []string
	Signal         RawSignal
	MatchedAt      time.Time
	Classification ClassificationResponse
}

type DeadLetter struct {
	Record   MatchedSignal
	Reason   string
	Attempts int
}

func toClassificationResponse(classification signal.Classification, classifier string, classifiedAt time.Time) ClassificationResponse {
	return ClassificationResponse{
		Topics: classification.Topics(), Sentiment: classification.Sentiment(), IsJobPosting: classification.IsJobPosting(),
		Summary: classification.Summary(), Language: classification.Language(), Classifier: classifier, ClassifiedAt: classifiedAt,
	}
}

func toEnrichedSignals(record MatchedSignal, result ClassificationResponse) []EnrichedSignal {
	enriched := make([]EnrichedSignal, 0, len(record.Matches))
	for _, found := range record.Matches {
		enriched = append(enriched, EnrichedSignal{
			TenantID: found.TenantID, WatchIDs: found.WatchIDs, Signal: record.Signal,
			MatchedAt: record.MatchedAt, Classification: result,
		})
	}
	return enriched
}
