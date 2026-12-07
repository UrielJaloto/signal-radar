package discovery

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

var (
	errPublish = errors.New("publish failed")
	errNetwork = errors.New("network down")
	probeNow   = time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
)

type memoryCatalog struct {
	targets []target.Target
}

func (c *memoryCatalog) IsKnown(key string) bool {
	return slices.ContainsFunc(c.targets, func(known target.Target) bool { return known.Key() == key })
}

func (c *memoryCatalog) FindTarget(key string) (target.Target, bool) {
	index := slices.IndexFunc(c.targets, func(known target.Target) bool { return known.Key() == key })
	if index < 0 {
		return target.Target{}, false
	}
	return c.targets[index], true
}

func (c *memoryCatalog) ListTargets() []target.Target {
	return slices.Clone(c.targets)
}

type recordingPublisher struct {
	published []target.Target
	err       error
}

func (p *recordingPublisher) PublishTargets(_ context.Context, targets []target.Target) error {
	if p.err != nil {
		return p.err
	}
	p.published = append(p.published, targets...)
	return nil
}

type fixedLease struct {
	isHeld bool
	err    error
}

func (l fixedLease) TryAcquire(context.Context) (bool, error) {
	return l.isHeld, l.err
}

type scriptedProber struct {
	outcomes map[string]ProbeOutcome
	failures map[string]error
	probed   []string
}

func (p *scriptedProber) Probe(_ context.Context, candidate target.Target) (ProbeOutcome, error) {
	p.probed = append(p.probed, candidate.Key())
	return p.outcomes[candidate.Key()], p.failures[candidate.Key()]
}

type fixedClock struct{}

func (fixedClock) Now() time.Time {
	return probeNow
}

func newTestTarget(t *testing.T, format, reference, state string, changedAt time.Time) target.Target {
	t.Helper()
	restored, err := target.RestoreTarget(target.Snapshot{Format: format, Reference: reference, Origin: target.OriginDiscovered, State: state, ChangedAt: changedAt})
	if err != nil {
		t.Fatal(err)
	}
	return restored
}

func newTestService(catalog *memoryCatalog, publisher *recordingPublisher, prober *scriptedProber, lease fixedLease, settings Settings) *Service {
	return NewService(settings, Dependencies{Catalog: catalog, Publisher: publisher, Lease: lease, Prober: prober, Clock: fixedClock{}})
}

func collectKeys(targets []target.Target) []string {
	keys := make([]string, len(targets))
	for index, found := range targets {
		keys[index] = found.Key()
	}
	return keys
}

func TestDiscoveryService_ExtractCandidates_NewAndKnown(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{newTestTarget(t, target.FormatLever, "beta", target.StateActive, probeNow)}}
	publisher := &recordingPublisher{}
	service := newTestService(catalog, publisher, &scriptedProber{}, fixedLease{}, Settings{})
	batch := []Mention{
		{Text: "Apply at https://jobs.lever.co/beta/123", URL: "https://example.com/post"},
		{Text: "We hire", URL: "https://boards.greenhouse.io/acme/jobs/1"},
		{Text: "duplicate https://boards.greenhouse.io/acme"},
	}
	if err := service.ExtractCandidates(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if keys := collectKeys(publisher.published); !slices.Equal(keys, []string{"greenhouse:acme"}) {
		t.Fatalf("published = %v", keys)
	}
	if publisher.published[0].State() != target.StateCandidate || publisher.published[0].Origin() != target.OriginDiscovered {
		t.Fatalf("candidate = %+v", publisher.published[0].Snapshot())
	}
}

func TestDiscoveryService_ExtractCandidates_OrganizationProbing(t *testing.T) {
	publisher := &recordingPublisher{}
	service := newTestService(&memoryCatalog{}, publisher, &scriptedProber{}, fixedLease{}, Settings{})
	if err := service.ExtractCandidates(context.Background(), []Mention{{Text: "Go role", Organization: "Acme Labs"}}); err != nil {
		t.Fatal(err)
	}
	if len(publisher.published) != len(target.SlugFormats()) {
		t.Fatalf("published = %v", collectKeys(publisher.published))
	}
	for _, candidate := range publisher.published {
		if candidate.Reference() != "acme-labs" || candidate.Origin() != target.OriginProbed {
			t.Fatalf("candidate = %+v", candidate.Snapshot())
		}
	}
}

func TestDiscoveryService_ExtractCandidates_NothingNew(t *testing.T) {
	publisher := &recordingPublisher{err: errPublish}
	service := newTestService(&memoryCatalog{}, publisher, &scriptedProber{}, fixedLease{}, Settings{})
	if err := service.ExtractCandidates(context.Background(), []Mention{{Text: "plain text", Organization: "!!!"}}); err != nil {
		t.Fatal(err)
	}
	if err := service.ExtractCandidates(context.Background(), []Mention{{Text: "https://jobs.ashbyhq.com/acme"}}); !errors.Is(err, errPublish) {
		t.Fatalf("error = %v", err)
	}
}

func TestDiscoveryService_ProbeCandidates_Cases(t *testing.T) {
	earlier := probeNow.Add(-time.Hour)
	catalog := &memoryCatalog{targets: []target.Target{
		newTestTarget(t, target.FormatGreenhouse, "valid", target.StateCandidate, earlier),
		newTestTarget(t, target.FormatGreenhouse, "missing", target.StateCandidate, earlier.Add(time.Minute)),
		newTestTarget(t, target.FormatGreenhouse, "wrong-shape", target.StateCandidate, earlier.Add(2*time.Minute)),
		newTestTarget(t, target.FormatGreenhouse, "over-cap", target.StateCandidate, earlier.Add(3*time.Minute)),
		newTestTarget(t, target.FormatGreenhouse, "unreachable", target.StateCandidate, earlier.Add(4*time.Minute)),
		newTestTarget(t, target.FormatLever, "stale", target.StatePaused, probeNow.Add(-48*time.Hour)),
		newTestTarget(t, target.FormatLever, "recent", target.StateRejected, earlier),
		newTestTarget(t, target.FormatLever, "running", target.StateActive, earlier),
	}}
	prober := &scriptedProber{
		outcomes: map[string]ProbeOutcome{
			"greenhouse:valid": ProbeValid, "greenhouse:missing": ProbeInvalid, "greenhouse:wrong-shape": ProbeInvalid,
			"greenhouse:over-cap": ProbeValid, "lever:stale": ProbeInvalid,
		},
		failures: map[string]error{"greenhouse:unreachable": errNetwork},
	}
	publisher := &recordingPublisher{}
	service := newTestService(catalog, publisher, prober, fixedLease{isHeld: true}, Settings{ProbeRate: 10, MaximumActive: 2})
	if _, err := service.ProbeCandidates(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(prober.probed, []string{"lever:stale", "greenhouse:valid", "greenhouse:missing", "greenhouse:wrong-shape", "greenhouse:over-cap", "greenhouse:unreachable"}) {
		t.Fatalf("probed = %v", prober.probed)
	}
	states := map[string]string{}
	for _, result := range publisher.published {
		states[result.Key()] = result.State()
	}
	want := map[string]string{
		"lever:stale": target.StatePaused, "greenhouse:valid": target.StateActive,
		"greenhouse:missing": target.StateRejected, "greenhouse:wrong-shape": target.StateRejected,
	}
	if len(states) != len(want) {
		t.Fatalf("states = %v", states)
	}
	for key, state := range want {
		if states[key] != state {
			t.Fatalf("states = %v", states)
		}
	}
}

func TestDiscoveryService_ProbeCandidates_RateLimit(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{
		newTestTarget(t, target.FormatAshby, "first", target.StateCandidate, probeNow.Add(-2*time.Hour)),
		newTestTarget(t, target.FormatAshby, "second", target.StateCandidate, probeNow.Add(-time.Hour)),
	}}
	prober := &scriptedProber{outcomes: map[string]ProbeOutcome{"ashby:first": ProbeInvalid}}
	publisher := &recordingPublisher{}
	service := newTestService(catalog, publisher, prober, fixedLease{isHeld: true}, Settings{ProbeRate: 1, MaximumActive: 10})
	if probed, err := service.ProbeCandidates(context.Background()); err != nil || probed != 1 || !slices.Equal(prober.probed, []string{"ashby:first"}) {
		t.Fatalf("probed = %v, error = %v", prober.probed, err)
	}
	publisher.err = errPublish
	if _, err := service.ProbeCandidates(context.Background()); !errors.Is(err, errPublish) {
		t.Fatalf("error = %v", err)
	}
}

func TestDiscoveryService_ProbeCandidates_LeaseHeld(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{newTestTarget(t, target.FormatAshby, "acme", target.StateCandidate, probeNow)}}
	prober := &scriptedProber{}
	publisher := &recordingPublisher{}
	service := newTestService(catalog, publisher, prober, fixedLease{isHeld: false}, Settings{ProbeRate: 5, MaximumActive: 5})
	if _, err := service.ProbeCandidates(context.Background()); err != nil || len(prober.probed) != 0 || len(publisher.published) != 0 {
		t.Fatalf("probed = %v, error = %v", prober.probed, err)
	}
	errLease := errors.New("lease store down")
	service = newTestService(catalog, publisher, prober, fixedLease{err: errLease}, Settings{ProbeRate: 5, MaximumActive: 5})
	if _, err := service.ProbeCandidates(context.Background()); !errors.Is(err, errLease) || len(prober.probed) != 0 {
		t.Fatalf("error = %v", err)
	}
}

func TestDiscoveryService_ProbeCandidates_NothingProbeable(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{newTestTarget(t, target.FormatAshby, "acme", target.StateActive, probeNow)}}
	publisher := &recordingPublisher{err: errPublish}
	service := newTestService(catalog, publisher, &scriptedProber{}, fixedLease{isHeld: true}, Settings{ProbeRate: 5, MaximumActive: 5})
	if _, err := service.ProbeCandidates(context.Background()); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestDiscoveryService_RecordHealth_PausesAfterTenFailures(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{newTestTarget(t, target.FormatLever, "acme", target.StateActive, probeNow.Add(-time.Hour))}}
	publisher := &recordingPublisher{}
	service := newTestService(catalog, publisher, &scriptedProber{}, fixedLease{}, Settings{})
	failure := HealthReport{Format: target.FormatLever, Reference: "acme", IsFailure: true}
	for attempt := range target.MaximumConsecutiveFailures {
		if err := service.RecordHealth(context.Background(), failure); err != nil {
			t.Fatalf("failure %d: %v", attempt+1, err)
		}
		if attempt < target.MaximumConsecutiveFailures-1 && len(publisher.published) != 0 {
			t.Fatalf("published after %d failures", attempt+1)
		}
	}
	if len(publisher.published) != 1 || publisher.published[0].State() != target.StatePaused {
		t.Fatalf("published = %v", collectKeys(publisher.published))
	}
	if counts := service.CountTargetsByState(); counts[target.StateActive] != 1 {
		t.Fatalf("counts = %v", counts)
	}
}

func TestDiscoveryService_RecordHealth_Errors(t *testing.T) {
	catalog := &memoryCatalog{targets: []target.Target{newTestTarget(t, target.FormatLever, "acme", target.StateActive, probeNow.Add(-time.Hour))}}
	publisher := &recordingPublisher{err: errPublish}
	service := newTestService(catalog, publisher, &scriptedProber{}, fixedLease{}, Settings{})
	if err := service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "ghost"}); !errors.Is(err, ErrUnknownTarget) {
		t.Fatalf("unknown error = %v", err)
	}
	if err := service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "acme", Items: 3}); err != nil {
		t.Fatalf("success error = %v", err)
	}
	for range target.MaximumConsecutiveFailures - 1 {
		service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "acme", IsFailure: true})
	}
	if err := service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "acme", IsFailure: true}); !errors.Is(err, errPublish) {
		t.Fatalf("publish error = %v", err)
	}
	publisher.err = nil
	if err := service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "acme", IsFailure: true}); err != nil {
		t.Fatalf("retried pause error = %v", err)
	}
	if err := service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "acme"}); !errors.Is(err, target.ErrInvalidTargetTransition) {
		t.Fatalf("transition error = %v", err)
	}
	catalog.targets = []target.Target{newTestTarget(t, target.FormatLever, "acme", target.StateActive, probeNow.Add(time.Minute))}
	if err := service.RecordHealth(context.Background(), HealthReport{Format: target.FormatLever, Reference: "acme"}); err != nil {
		t.Fatalf("reactivated error = %v", err)
	}
}
