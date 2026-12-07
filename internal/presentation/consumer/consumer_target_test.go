package consumer

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
)

type fakeTargetApplier struct {
	changes []discovery.TargetChange
}

func (f *fakeTargetApplier) ApplyTargetChanges(changes []discovery.TargetChange) int {
	f.changes = append(f.changes, changes...)
	return len(changes)
}

type fakeExtractor struct {
	mentions []discovery.Mention
	failure  error
}

func (f *fakeExtractor) ExtractCandidates(_ context.Context, batch []discovery.Mention) error {
	f.mentions = append(f.mentions, batch...)
	return f.failure
}

func TestFollowTargets_AppliesChangesTombstonesAndSkips(t *testing.T) {
	applier, skips := &fakeTargetApplier{}, &fakeSkips{}
	active := `{"version":1,"format":"greenhouse","reference":"acme","origin":"discovered","state":"active","changed_at":"2026-11-01T10:00:00Z","consecutive_failures":2,"items":7}`
	FollowTargets(applier, skips)(context.Background(), []Record{
		{Topic: "catalog.targets", Key: []byte("greenhouse:acme"), Value: []byte(active)},
		{Topic: "catalog.targets", Key: []byte("lever:gone")},
		{Topic: "catalog.targets", Key: []byte("lever:bad"), Value: []byte(`{"version":1,"format":"lever","reference":"Not A Slug","origin":"discovered","state":"active"}`)},
		{Topic: "catalog.targets", Key: []byte("lever:broken"), Value: []byte("{")},
	})
	if len(applier.changes) != 2 || skips.count() != 2 {
		t.Fatalf("changes %+v skips %d", applier.changes, skips.count())
	}
	snapshot := applier.changes[0].Target.Snapshot()
	if applier.changes[0].Key != "greenhouse:acme" || snapshot.State != "active" || snapshot.Health.Items != 7 || snapshot.Health.ConsecutiveFailures != 2 || !snapshot.Health.LastSuccessAt.IsZero() {
		t.Fatalf("restored %+v", snapshot)
	}
	if !reflect.DeepEqual(applier.changes[1], discovery.TargetChange{Key: "lever:gone", IsDeleted: true}) {
		t.Fatalf("tombstone %+v", applier.changes[1])
	}
}

func TestDiscoveryHandler_HandleBatch(t *testing.T) {
	extractor, skips := &fakeExtractor{}, &fakeSkips{}
	withdrawn := Record{Topic: "signals.raw", Offset: 3, Value: []byte(`{"version":1,"source":"document","external_id":"x","kind":"withdrawn"}`)}
	batch := append(records(0, 0, 1), withdrawn, Record{Topic: "signals.raw", Offset: 4, Value: []byte("{")})
	result, err := NewDiscoveryHandler(extractor, skips).HandleBatch(context.Background(), batch)
	if err != nil || len(extractor.mentions) != 2 || skips.count() != 1 || result.CommitOffsets[0] != 5 {
		t.Fatalf("result %v err %v mentions %d skips %d", result, err, len(extractor.mentions), skips.count())
	}
	extractor.mentions = nil
	if result, _ := NewDiscoveryHandler(extractor, skips).HandleBatch(context.Background(), []Record{withdrawn}); extractor.mentions != nil || result.CommitOffsets[0] != 4 {
		t.Fatalf("nothing to extract: %v", result)
	}
	extractor.failure = outageError{}
	if result, err := NewDiscoveryHandler(extractor, skips).HandleBatch(context.Background(), records(2, 0)); err != nil || !reflect.DeepEqual(result.PausedPartitions, []int32{2}) {
		t.Fatalf("outage: %v %v", result, err)
	}
	extractor.failure = errPlain
	if _, err := NewDiscoveryHandler(extractor, skips).HandleBatch(context.Background(), records(2, 0)); !errors.Is(err, errPlain) {
		t.Fatalf("plain = %v", err)
	}
}
