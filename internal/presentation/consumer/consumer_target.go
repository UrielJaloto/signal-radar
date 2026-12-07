package consumer

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/events/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
)

type TargetApplier interface {
	ApplyTargetChanges(changes []discovery.TargetChange) int
}

type CandidateExtractor interface {
	ExtractCandidates(ctx context.Context, batch []discovery.Mention) error
}

type DiscoveryHandler struct {
	extractor CandidateExtractor
	skips     SkipRecorder
}

func FollowTargets(applier TargetApplier, skips SkipRecorder) func(context.Context, []Record) {
	return func(_ context.Context, records []Record) {
		applier.ApplyTargetChanges(decodeCounting(records, skips, decodeTargetChange))
	}
}

func NewDiscoveryHandler(extractor CandidateExtractor, skips SkipRecorder) *DiscoveryHandler {
	return &DiscoveryHandler{extractor: extractor, skips: skips}
}

func (h *DiscoveryHandler) HandleBatch(ctx context.Context, records []Record) (BatchResult, error) {
	signals := decodeCounting(records, h.skips, decodeRawSignal)
	mentions := make([]discovery.Mention, 0, len(signals))
	for _, raw := range signals {
		if raw.Kind == signal.KindWithdrawn {
			continue
		}
		mentions = append(mentions, discovery.Mention{Text: raw.Text, URL: raw.URL, Organization: raw.Attributes[signal.AttributeOrganization]})
	}
	if len(mentions) == 0 {
		return commitEveryOffset(records), nil
	}
	return settleWhole(records, h.extractor.ExtractCandidates(ctx, mentions))
}

func decodeTargetChange(record Record) (discovery.TargetChange, error) {
	key := string(record.Key)
	if record.Value == nil {
		return discovery.TargetChange{Key: key, IsDeleted: true}, nil
	}
	message := &eventsv1.TargetChange{}
	if err := decodeEvent(record, message); err != nil {
		return discovery.TargetChange{}, err
	}
	restored, err := target.RestoreTarget(target.Snapshot{
		Format: message.GetFormat(), Reference: message.GetReference(), Origin: message.GetOrigin(), State: message.GetState(),
		ChangedAt: readMoment(message.GetChangedAt()),
		Health: target.Health{
			LastSuccessAt: readMoment(message.GetLastSuccessAt()), LastFailureAt: readMoment(message.GetLastFailureAt()),
			ConsecutiveFailures: int(message.GetConsecutiveFailures()), Items: int(message.GetItems()),
		},
	})
	if err != nil {
		return discovery.TargetChange{}, err
	}
	return discovery.TargetChange{Key: restored.Key(), Target: restored}, nil
}

func readMoment(moment *timestamppb.Timestamp) time.Time {
	if moment == nil {
		return time.Time{}
	}
	return moment.AsTime()
}
