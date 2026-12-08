package matching

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

type WatchKey struct {
	TenantID string
	WatchID  string
}

type WatchChange struct {
	TenantID  string
	WatchID   string
	IsDeleted bool
	Name      string
	Query     string
	Sources   []string
	Languages []string
	IsEnabled bool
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

type TenantMatch struct {
	TenantID string
	WatchIDs []string
}

type MatchedSignal struct {
	Signal    RawSignal
	Matches   []TenantMatch
	MatchedAt time.Time
}

type MatchReport struct {
	MatchedCount   int
	InvalidRecords []RawSignal
}

func toSignal(raw RawSignal) (signal.Signal, error) {
	return signal.NewSignal(signal.SignalInput{
		Source: raw.Source, ExternalID: raw.ExternalID, URL: raw.URL, AuthorHandle: raw.AuthorHandle,
		Language: raw.Language, Text: raw.Text, PublishedAt: raw.Times.PublishedAt, ReceivedAt: raw.Times.ReceivedAt,
	})
}

func toMatchedSignal(raw RawSignal, matches []match.Match, matchedAt time.Time) MatchedSignal {
	tenantMatches := make([]TenantMatch, 0, len(matches))
	for _, found := range matches {
		tenantMatches = append(tenantMatches, TenantMatch{TenantID: found.TenantID(), WatchIDs: found.WatchIDs()})
	}
	return MatchedSignal{Signal: raw, Matches: tenantMatches, MatchedAt: matchedAt}
}
