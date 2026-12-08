package kafka

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const eventVersion = 1

func buildRawMessage(raw ingestion.RawSignal) *eventsv1.RawSignal {
	return &eventsv1.RawSignal{
		Version: eventVersion, Source: raw.Source, ExternalId: raw.ExternalID, Fingerprint: raw.Fingerprint, Url: raw.URL,
		AuthorHandle: raw.AuthorHandle, Language: raw.Language, Text: raw.Text,
		PublishedAt: toTimestamp(raw.Times.PublishedAt), ReceivedAt: toTimestamp(raw.Times.ReceivedAt),
		Attributes: raw.Attributes,
		Kind:       raw.Kind,
	}
}

func buildMatchedMessage(matched matching.MatchedSignal) *eventsv1.MatchedSignal {
	message := &eventsv1.MatchedSignal{
		Version: eventVersion, Signal: buildRawMessage(ingestion.RawSignal(matched.Signal)), MatchedAt: toTimestamp(matched.MatchedAt),
	}
	for _, match := range matched.Matches {
		message.Matches = append(message.Matches, &eventsv1.TenantMatch{TenantId: match.TenantID, WatchIds: match.WatchIDs})
	}
	return message
}

func buildReplayedMessage(matched deadletter.MatchedSignal) *eventsv1.MatchedSignal {
	message := buildMatchedMessage(matching.MatchedSignal{Signal: matching.RawSignal(matched.Signal), MatchedAt: matched.MatchedAt})
	for _, match := range matched.Matches {
		message.Matches = append(message.Matches, &eventsv1.TenantMatch{TenantId: match.TenantID, WatchIds: match.WatchIDs})
	}
	return message
}

func buildDeadLetterMessage(letter enrichment.DeadLetter) *eventsv1.MatchedSignal {
	message := buildMatchedMessage(matching.MatchedSignal{Signal: matching.RawSignal(letter.Record.Signal), MatchedAt: letter.Record.MatchedAt})
	for _, match := range letter.Record.Matches {
		message.Matches = append(message.Matches, &eventsv1.TenantMatch{TenantId: match.TenantID, WatchIds: match.WatchIDs})
	}
	return message
}

func buildEnrichedMessage(enriched enrichment.EnrichedSignal) *eventsv1.EnrichedSignal {
	classification := enriched.Classification
	return &eventsv1.EnrichedSignal{
		Version: eventVersion, TenantId: enriched.TenantID, WatchIds: enriched.WatchIDs,
		Signal: buildRawMessage(ingestion.RawSignal(enriched.Signal)), MatchedAt: toTimestamp(enriched.MatchedAt),
		Classification: &eventsv1.Classification{
			Topics: classification.Topics, Sentiment: classification.Sentiment, IsJobPosting: classification.IsJobPosting,
			Summary: classification.Summary, Language: classification.Language,
		},
		ClassifiedAt: toTimestamp(classification.ClassifiedAt), Classifier: classification.Classifier,
	}
}

func buildRuleFailureMessage(failure alerting.RuleFailure, reportedAt time.Time) *eventsv1.RuleFailure {
	return &eventsv1.RuleFailure{Version: eventVersion, TenantId: failure.TenantID, RuleId: failure.RuleID, ReportedAt: toTimestamp(reportedAt)}
}

func buildSpikeMessage(spike trending.Spike) *eventsv1.Spike {
	return &eventsv1.Spike{
		Version: eventVersion, TenantId: spike.TenantID, WatchId: spike.WatchID, Hour: toTimestamp(spike.Hour),
		RecentCount: int32(spike.RecentCount), BaselineAverage: spike.BaselineAverage, DetectedAt: toTimestamp(spike.DetectedAt),
	}
}

func buildTargetChangeMessage(snapshot target.Snapshot) *eventsv1.TargetChange {
	return &eventsv1.TargetChange{
		Version: eventVersion, Format: snapshot.Format, Reference: snapshot.Reference, Origin: snapshot.Origin, State: snapshot.State,
		ChangedAt: toTimestamp(snapshot.ChangedAt), LastSuccessAt: toTimestamp(snapshot.Health.LastSuccessAt),
		LastFailureAt: toTimestamp(snapshot.Health.LastFailureAt), ConsecutiveFailures: int32(snapshot.Health.ConsecutiveFailures),
		Items: int32(snapshot.Health.Items),
	}
}

func buildWatchChangeMessage(event outbox.WatchEvent) *eventsv1.WatchChange {
	return &eventsv1.WatchChange{
		Version: eventVersion, TenantId: event.TenantID, WatchId: event.WatchID, Name: event.Name, Query: event.Query,
		Sources: event.Sources, Languages: event.Languages, IsEnabled: event.IsEnabled, ChangedAt: toTimestamp(event.ChangedAt),
	}
}

func buildRuleChangeMessage(event outbox.RuleEvent) *eventsv1.RuleChange {
	return &eventsv1.RuleChange{
		Version: eventVersion, TenantId: event.TenantID, RuleId: event.RuleID, WatchId: event.WatchID, Kind: event.Kind,
		Destination: event.Destination, IsEnabled: event.IsEnabled, SecretCiphertext: event.SecretCiphertext,
		Filters: &eventsv1.RuleFilters{
			IsJobPostingOnly: event.Filters.IsJobPostingOnly, Sentiment: event.Filters.Sentiment, Topic: event.Filters.Topic,
		},
		ChangedAt: toTimestamp(event.ChangedAt),
	}
}

func readDeadLetter(message *eventsv1.MatchedSignal) deadletter.MatchedSignal {
	raw := message.GetSignal()
	matched := deadletter.MatchedSignal{
		Version: int(message.GetVersion()), MatchedAt: message.GetMatchedAt().AsTime(),
		Signal: deadletter.RawSignal{
			Source: raw.GetSource(), ExternalID: raw.GetExternalId(), Fingerprint: raw.GetFingerprint(), URL: raw.GetUrl(),
			AuthorHandle: raw.GetAuthorHandle(), Language: raw.GetLanguage(), Text: raw.GetText(),
			Times:      deadletter.SignalTimes{PublishedAt: raw.GetPublishedAt().AsTime(), ReceivedAt: raw.GetReceivedAt().AsTime()},
			Attributes: raw.GetAttributes(),
			Kind:       raw.GetKind(),
		},
	}
	for _, match := range message.GetMatches() {
		matched.Matches = append(matched.Matches, deadletter.TenantMatch{TenantID: match.GetTenantId(), WatchIDs: match.GetWatchIds()})
	}
	return matched
}

func toTimestamp(moment time.Time) *timestamppb.Timestamp {
	if moment.IsZero() {
		return nil
	}
	return timestamppb.New(moment)
}
