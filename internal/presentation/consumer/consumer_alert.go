package consumer

import (
	"context"
	"errors"
	"fmt"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
)

type AlertEvaluator interface {
	EvaluateBatch(ctx context.Context, records []alerting.EnrichedSignal) (int, error)
}

type SpikeEvaluator interface {
	EvaluateSpikes(ctx context.Context, spikes []alerting.Spike) (int, error)
}

type AlertHandler struct {
	evaluator AlertEvaluator
	skips     SkipRecorder
}

type SpikeHandler struct {
	evaluator SpikeEvaluator
	skips     SkipRecorder
}

type RuleChangeDecoder struct {
	decrypter SecretDecrypter
}

func NewAlertHandler(evaluator AlertEvaluator, skips SkipRecorder) *AlertHandler {
	return &AlertHandler{evaluator: evaluator, skips: skips}
}

func NewSpikeHandler(evaluator SpikeEvaluator, skips SkipRecorder) *SpikeHandler {
	return &SpikeHandler{evaluator: evaluator, skips: skips}
}

func NewRuleChangeDecoder(decrypter SecretDecrypter) RuleChangeDecoder {
	return RuleChangeDecoder{decrypter: decrypter}
}

func (h *AlertHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	signals := decodeCounting(records, h.skips, decodeAlertSignal)
	if len(signals) == 0 {
		return commitEveryOffset(records), nil
	}
	_, err := h.evaluator.EvaluateBatch(ctx, signals)
	return settleWhole(records, err)
}

func (h *SpikeHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	spikes := decodeCounting(records, h.skips, decodeSpike)
	if len(spikes) == 0 {
		return commitEveryOffset(records), nil
	}
	_, err := h.evaluator.EvaluateSpikes(ctx, spikes)
	return settleWhole(records, err)
}

func (d RuleChangeDecoder) DecodeRuleChanges(records []Record) ([]alerting.RuleChange, error) {
	changes, failures := decodeEach(records, d.decodeRuleChange)
	return changes, errors.Join(failures...)
}

func (d RuleChangeDecoder) decodeRuleChange(record Record) (alerting.RuleChange, error) {
	tenantID, ruleID, err := splitKey(record.Key)
	if err != nil {
		return alerting.RuleChange{}, err
	}
	if record.Value == nil {
		return alerting.RuleChange{TenantID: tenantID, RuleID: ruleID, IsDeleted: true}, nil
	}
	message := &eventsv1.RuleChange{}
	if err := decodeEvent(record, message); err != nil {
		return alerting.RuleChange{}, err
	}
	secret, err := d.decryptSecret(message.GetSecretCiphertext())
	if err != nil {
		return alerting.RuleChange{}, fmt.Errorf("decrypting secret of rule %s: %w", ruleID, err)
	}
	filters := message.GetFilters()
	return alerting.RuleChange{
		TenantID: tenantID, RuleID: ruleID, WatchID: message.GetWatchId(), Kind: message.GetKind(), Destination: message.GetDestination(),
		Filters:   alert.Filters{IsJobPostingOnly: filters.GetIsJobPostingOnly(), Sentiment: filters.GetSentiment(), Topic: filters.GetTopic()},
		IsEnabled: message.GetIsEnabled(), Secret: secret, ChangedAt: message.GetChangedAt().AsTime(),
	}, nil
}

func (d RuleChangeDecoder) decryptSecret(sealed []byte) (string, error) {
	if len(sealed) == 0 {
		return "", nil
	}
	plain, err := d.decrypter.Decrypt(sealed)
	return string(plain), err
}

func decodeAlertSignal(record Record) (alerting.EnrichedSignal, error) {
	enriched, err := decodeEnrichedSignal(record)
	if err != nil {
		return alerting.EnrichedSignal{}, err
	}
	classification := enriched.Classification
	return alerting.EnrichedSignal{
		TenantID: enriched.TenantID, WatchIDs: enriched.WatchIDs, Signal: alerting.RawSignal(enriched.Signal), MatchedAt: enriched.MatchedAt,
		Classification: alerting.Classification{
			Topics: classification.Topics, Sentiment: classification.Sentiment, IsJobPosting: classification.IsJobPosting,
			Summary: classification.Summary, Language: classification.Language,
		},
	}, nil
}

func decodeSpike(record Record) (alerting.Spike, error) {
	message := &eventsv1.Spike{}
	if err := decodeEvent(record, message); err != nil {
		return alerting.Spike{}, err
	}
	return alerting.Spike{
		TenantID: message.GetTenantId(), WatchID: message.GetWatchId(), Hour: message.GetHour().AsTime(),
		RecentCount: int64(message.GetRecentCount()), BaselineAverage: message.GetBaselineAverage(), DetectedAt: message.GetDetectedAt().AsTime(),
	}, nil
}
