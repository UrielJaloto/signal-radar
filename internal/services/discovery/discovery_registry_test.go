package discovery

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

func newRequester(t *testing.T, role string) actor.Actor {
	t.Helper()
	requester, err := actor.NewUserActor(actor.UserInput{TenantID: "tenant-1", UserID: "user-1", Role: role, RequestID: "request-1"})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func newFailingTarget(t *testing.T, reference string, failures int) target.Target {
	t.Helper()
	restored, err := target.RestoreTarget(target.Snapshot{
		Format: target.FormatLever, Reference: reference, Origin: target.OriginConfigured, State: target.StateActive,
		Health: target.Health{ConsecutiveFailures: failures},
	})
	if err != nil {
		t.Fatal(err)
	}
	return restored
}

func TestRegistry_ListTargets_FailingFirstAndFiltered(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{
		newFailingTarget(t, "healthy", 0), newFailingTarget(t, "broken", 4),
		newTestTarget(t, target.FormatAshby, "waiting", target.StateCandidate, probeNow),
	}}
	registry := NewRegistry(catalog, &recordingPublisher{}, fixedClock{})
	viewer := newRequester(t, tenant.RoleViewer)
	listed, err := registry.ListTargets(context.Background(), viewer, TargetFilter{})
	if err != nil || !slices.Equal(collectKeys(listed), []string{"lever:broken", "lever:healthy", "ashby:waiting"}) {
		t.Fatalf("listed = %v, error = %v", collectKeys(listed), err)
	}
	listed, err = registry.ListTargets(context.Background(), viewer, TargetFilter{State: target.StateCandidate, Origin: target.OriginDiscovered})
	if err != nil || !slices.Equal(collectKeys(listed), []string{"ashby:waiting"}) {
		t.Fatalf("filtered = %v, error = %v", collectKeys(listed), err)
	}
	for _, filter := range []TargetFilter{{State: "gone"}, {Origin: "rumour"}} {
		if _, err := registry.ListTargets(context.Background(), viewer, filter); !errors.Is(err, ErrInvalidFilter) {
			t.Fatalf("%+v: error = %v", filter, err)
		}
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := registry.ListTargets(canceled, viewer, TargetFilter{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled = %v", err)
	}
}

func TestRegistry_CreateTarget(t *testing.T) {
	catalog, publisher := &memoryCatalog{targets: []target.Target{newFailingTarget(t, "known", 0)}}, &recordingPublisher{}
	registry := NewRegistry(catalog, publisher, fixedClock{})
	owner := newRequester(t, tenant.RoleOwner)
	created, err := registry.CreateTarget(context.Background(), owner, TargetInput{Format: target.FormatGreenhouse, Reference: "acme"})
	if err != nil || created.State() != target.StateCandidate || created.Origin() != target.OriginConfigured || len(publisher.published) != 1 {
		t.Fatalf("created = %+v, error = %v", created.Snapshot(), err)
	}
	cases := []struct {
		requester actor.Actor
		input     TargetInput
		expected  error
	}{
		{requester: newRequester(t, tenant.RoleEditor), input: TargetInput{Format: target.FormatGreenhouse, Reference: "acme"}, expected: ErrForbidden},
		{requester: owner, input: TargetInput{Format: target.FormatGreenhouse, Reference: "a/b"}, expected: target.ErrInvalidTarget},
		{requester: owner, input: TargetInput{Format: target.FormatLever, Reference: "known"}, expected: ErrTargetExists},
	}
	for _, testCase := range cases {
		if _, err := registry.CreateTarget(context.Background(), testCase.requester, testCase.input); !errors.Is(err, testCase.expected) {
			t.Fatalf("%+v: error = %v", testCase.input, err)
		}
	}
	publisher.err = errPublish
	if _, err := registry.CreateTarget(context.Background(), owner, TargetInput{Format: target.FormatAshby, Reference: "acme"}); !errors.Is(err, errPublish) {
		t.Fatalf("publish failure = %v", err)
	}
}

func TestRegistry_ChangeTargetState(t *testing.T) {
	catalog, publisher := &memoryCatalog{targets: []target.Target{newFailingTarget(t, "acme", 2)}}, &recordingPublisher{}
	registry := NewRegistry(catalog, publisher, fixedClock{})
	owner := newRequester(t, tenant.RoleOwner)
	paused, err := registry.ChangeTargetState(context.Background(), owner, StateInput{Format: target.FormatLever, Reference: "acme", State: target.StatePaused})
	if err != nil || paused.State() != target.StatePaused || !paused.ChangedAt().Equal(probeNow) || len(publisher.published) != 1 {
		t.Fatalf("paused = %+v, error = %v", paused.Snapshot(), err)
	}
	catalog.targets[0] = paused
	if active, err := registry.ChangeTargetState(context.Background(), owner, StateInput{Format: target.FormatLever, Reference: "acme", State: target.StateActive}); err != nil || active.State() != target.StateActive {
		t.Fatalf("active = %+v, error = %v", active.Snapshot(), err)
	}
	cases := []struct {
		requester actor.Actor
		input     StateInput
		expected  error
	}{
		{requester: newRequester(t, tenant.RoleViewer), input: StateInput{Format: target.FormatLever, Reference: "acme", State: target.StatePaused}, expected: ErrForbidden},
		{requester: owner, input: StateInput{Format: target.FormatLever, Reference: "ghost", State: target.StatePaused}, expected: ErrUnknownTarget},
		{requester: owner, input: StateInput{Format: target.FormatLever, Reference: "acme", State: target.StateRejected}, expected: target.ErrInvalidTargetTransition},
		{requester: owner, input: StateInput{Format: target.FormatLever, Reference: "acme", State: target.StateActive}, expected: target.ErrInvalidTargetTransition},
	}
	catalog.targets[0] = newFailingTarget(t, "acme", 0)
	for _, testCase := range cases {
		if _, err := registry.ChangeTargetState(context.Background(), testCase.requester, testCase.input); !errors.Is(err, testCase.expected) {
			t.Fatalf("%+v: error = %v", testCase.input, err)
		}
	}
}
