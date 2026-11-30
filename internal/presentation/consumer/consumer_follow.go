package consumer

import (
	"context"

	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
)

type WatchApplier interface {
	ApplyWatchChanges(changes []matching.WatchChange) int
}

type RuleApplier interface {
	ApplyRuleChanges(changes []alerting.RuleChange) int
}

func (WatchChangeDecoder) FollowWatches(applier WatchApplier, skips SkipRecorder) func(context.Context, []Record) {
	return func(_ context.Context, records []Record) {
		applier.ApplyWatchChanges(decodeCounting(records, skips, decodeWatchChange))
	}
}

func (d RuleChangeDecoder) FollowRules(applier RuleApplier, skips SkipRecorder) func(context.Context, []Record) {
	return func(_ context.Context, records []Record) {
		applier.ApplyRuleChanges(decodeCounting(records, skips, d.decodeRuleChange))
	}
}
