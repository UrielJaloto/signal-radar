package probe

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func serve(handler http.Handler, target string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, target, nil))
	return recorder
}

func passing(context.Context) error { return nil }

func TestNewHandler_Healthz(t *testing.T) {
	failing := ReadinessCheck{Name: "postgres", Check: func(context.Context) error { return errors.New("down") }}
	response := serve(NewHandler(ProbeDependencies{Checks: []ReadinessCheck{failing}, Metrics: http.NotFoundHandler()}), "/healthz")
	if response.Code != http.StatusOK || response.Body.String() != "ok" {
		t.Fatalf("healthz = %d %q", response.Code, response.Body.String())
	}
}

func TestNewHandler_Readyz_Cases(t *testing.T) {
	blocking := ReadinessCheck{Name: "redis", Check: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	failing := ReadinessCheck{Name: "postgres", Check: func(context.Context) error { return errors.New("password authentication failed") }}
	cases := []struct {
		checks []ReadinessCheck
		status int
		body   string
	}{
		{[]ReadinessCheck{{Name: "oidc", Check: passing}}, http.StatusOK, `{"failed":[]}`},
		{[]ReadinessCheck{{Name: "oidc", Check: passing}, failing}, http.StatusServiceUnavailable, `{"failed":["postgres"]}`},
		{[]ReadinessCheck{blocking, failing}, http.StatusServiceUnavailable, `{"failed":["postgres","redis"]}`},
	}
	for index, testCase := range cases {
		response := serve(NewHandler(ProbeDependencies{Checks: testCase.checks, CheckTimeout: 50 * time.Millisecond, Metrics: http.NotFoundHandler()}), "/readyz")
		if response.Code != testCase.status || strings.TrimSpace(response.Body.String()) != testCase.body || strings.Contains(response.Body.String(), "password") {
			t.Fatalf("case %d = %d %s", index, response.Code, response.Body.String())
		}
	}
}

func TestNewHandler_Metrics(t *testing.T) {
	metrics := http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("radar_up 1")) })
	response := serve(NewHandler(ProbeDependencies{Metrics: metrics}), "/metrics")
	if response.Code != http.StatusOK || response.Body.String() != "radar_up 1" {
		t.Fatalf("metrics = %d %q", response.Code, response.Body.String())
	}
}

func TestNewHandler_Profiling_MountedOnlyWhenEnabled(t *testing.T) {
	cases := map[bool]int{false: http.StatusNotFound, true: http.StatusOK}
	for enabled, want := range cases {
		handler := NewHandler(ProbeDependencies{Metrics: http.NotFoundHandler(), Profiling: enabled})
		if response := serve(handler, "/debug/pprof/"); response.Code != want {
			t.Fatalf("profiling=%v: /debug/pprof/ = %d, want %d", enabled, response.Code, want)
		}
	}
}

type fakeResource struct {
	name string
	err  error
}

func (r fakeResource) Name() string { return r.name }

func (r fakeResource) Open(context.Context) error { return r.err }

func TestBuildReadinessChecks_ShutdownFirstThenResources(t *testing.T) {
	errDown := errors.New("down")
	checks := BuildReadinessChecks(passing, []fakeResource{{name: "kafka"}, {name: "postgres", err: errDown}})
	if len(checks) != 3 || checks[0].Name != "shutdown" || checks[1].Name != "kafka" || checks[2].Name != "postgres" {
		t.Fatalf("checks = %+v", checks)
	}
	if checks[1].Check(context.Background()) != nil || !errors.Is(checks[2].Check(context.Background()), errDown) {
		t.Fatal("resource checks do not call Open")
	}
}
