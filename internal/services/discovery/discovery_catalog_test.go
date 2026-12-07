package discovery

import (
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

func TestTargetCatalog_ApplyTargetChanges(t *testing.T) {
	catalog := NewTargetCatalog()
	lever, err := target.NewTarget(target.FormatLever, "acme", target.OriginDiscovered)
	if err != nil {
		t.Fatal(err)
	}
	greenhouse, err := target.NewTarget(target.FormatGreenhouse, "acme", target.OriginConfigured)
	if err != nil {
		t.Fatal(err)
	}
	if applied := catalog.ApplyTargetChanges([]TargetChange{{Key: lever.Key(), Target: lever}, {Key: greenhouse.Key(), Target: greenhouse}}); applied != 2 {
		t.Fatalf("applied = %d", applied)
	}
	listed := catalog.ListTargets()
	if len(listed) != 2 || listed[0].Key() != greenhouse.Key() || !catalog.IsKnown(lever.Key()) {
		t.Fatalf("listed = %v", listed)
	}
	catalog.ApplyTargetChanges([]TargetChange{{Key: lever.Key(), IsDeleted: true}})
	if _, isKnown := catalog.FindTarget(lever.Key()); isKnown || len(catalog.ListTargets()) != 1 {
		t.Fatal("deleted target still listed")
	}
}
