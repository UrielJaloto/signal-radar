package source

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
)

type fixedTargets []target.Target

func (f fixedTargets) ListTargets() []target.Target {
	return f
}

func buildTestTarget(t *testing.T, format, reference, state string) target.Target {
	t.Helper()
	built, err := target.RestoreTarget(target.Snapshot{Format: format, Reference: reference, Origin: target.OriginDiscovered, State: state})
	if err != nil {
		t.Fatal(err)
	}
	return built
}

func startProbeBoard(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/valid":
			writer.Write([]byte(`{"jobs":[]}`))
		case "/broken":
			writer.Write([]byte("not json"))
		case "/busy":
			writer.WriteHeader(http.StatusServiceUnavailable)
		case "/limited":
			writer.WriteHeader(http.StatusTooManyRequests)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func buildRouter(t *testing.T, template string, lister TargetLister) (*DocumentRouter, *DocumentConnector) {
	t.Helper()
	dependencies, _, _ := newDependencies(newFakeClock())
	settings := DocumentSettings{
		PollInterval: time.Minute, Concurrency: 1,
		URLTemplates: map[string]string{target.FormatAshby: template},
		Seeds:        map[string][]string{target.FormatAshby: {"seeded"}},
	}
	format := buildSlugFormat(target.FormatAshby, settings.URLTemplates, parseAshbyItems)
	connector := NewDocumentConnector(format, settings, dependencies, &memorySeen{seen: map[string]bool{}}, newMemoryHistory())
	return NewDocumentRouter([]*DocumentConnector{connector}, settings.Seeds, lister), connector
}

func TestDocumentRouter_Probe(t *testing.T) {
	router, _ := buildRouter(t, startProbeBoard(t)+"/{slug}", fixedTargets{})
	cases := []struct {
		candidate target.Target
		outcome   discovery.ProbeOutcome
		isFailure bool
	}{
		{candidate: buildTestTarget(t, target.FormatAshby, "valid", target.StateCandidate), outcome: discovery.ProbeValid},
		{candidate: buildTestTarget(t, target.FormatAshby, "missing", target.StateCandidate), outcome: discovery.ProbeInvalid},
		{candidate: buildTestTarget(t, target.FormatAshby, "broken", target.StateCandidate), outcome: discovery.ProbeInvalid},
		{candidate: buildTestTarget(t, target.FormatAshby, "busy", target.StateCandidate), outcome: discovery.ProbeInvalid, isFailure: true},
		{candidate: buildTestTarget(t, target.FormatAshby, "limited", target.StateCandidate), outcome: discovery.ProbeInvalid, isFailure: true},
		{candidate: buildTestTarget(t, target.FormatLever, "valid", target.StateCandidate), outcome: discovery.ProbeInvalid},
	}
	for _, testCase := range cases {
		outcome, err := router.Probe(context.Background(), testCase.candidate)
		if outcome != testCase.outcome || (err != nil) != testCase.isFailure {
			t.Fatalf("%s: outcome = %v, error = %v", testCase.candidate.Key(), outcome, err)
		}
	}
}

func TestDocumentRouter_Probe_UnreachableAndUnbuildable(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	unreachable, _ := buildRouter(t, closed.URL+"/{slug}", fixedTargets{})
	candidate := buildTestTarget(t, target.FormatAshby, "valid", target.StateCandidate)
	if outcome, err := unreachable.Probe(context.Background(), candidate); outcome != discovery.ProbeInvalid || err == nil {
		t.Fatalf("unreachable: outcome = %v, error = %v", outcome, err)
	}
	if outcome, err := connectorOf(unreachable).probeDocument(context.Background(), "Not A Slug"); outcome != discovery.ProbeInvalid || err != nil {
		t.Fatalf("invalid reference: outcome = %v, error = %v", outcome, err)
	}
	unbuildable, _ := buildRouter(t, "http://boards.example/\x7f{slug}", fixedTargets{})
	if outcome, err := unbuildable.Probe(context.Background(), candidate); outcome != discovery.ProbeInvalid || err != nil {
		t.Fatalf("unbuildable: outcome = %v, error = %v", outcome, err)
	}
	if _, _, err := connectorOf(unbuildable).fetchDocument(context.Background(), "valid"); err == nil {
		t.Fatal("unbuildable: fetch built a request")
	}
}

func TestDocumentRouter_RouteTargets_SeedsPlusActive(t *testing.T) {
	known := fixedTargets{
		buildTestTarget(t, target.FormatAshby, "discovered", target.StateActive),
		buildTestTarget(t, target.FormatAshby, "seeded", target.StateActive),
		buildTestTarget(t, target.FormatAshby, "waiting", target.StateCandidate),
		buildTestTarget(t, target.FormatAshby, "resting", target.StatePaused),
		buildTestTarget(t, target.FormatLever, "elsewhere", target.StateActive),
	}
	router, connector := buildRouter(t, "https://boards.example/{slug}", known)
	if routed, err := router.RouteTargets(context.Background()); err != nil || routed != 2 {
		t.Fatalf("routed = %d, error = %v", routed, err)
	}
	if got := *connector.targets.Load(); !reflect.DeepEqual(got, []string{"seeded", "discovered"}) {
		t.Fatalf("routed = %v", got)
	}
}

func connectorOf(router *DocumentRouter) *DocumentConnector {
	return router.connectors[target.FormatAshby]
}
