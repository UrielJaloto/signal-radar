package probe

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/pprof"
	"slices"
	"sync"
	"time"
)

type ReadinessCheck struct {
	Name  string
	Check func(ctx context.Context) error
}

type readinessResource interface {
	Name() string
	Open(ctx context.Context) error
}

type ProbeDependencies struct {
	Metrics      http.Handler
	Checks       []ReadinessCheck
	CheckTimeout time.Duration
	Profiling    bool
}

type readinessReport struct {
	Failed []string `json:"failed"`
}

func BuildReadinessChecks[R readinessResource](drainCheck func(ctx context.Context) error, resources []R) []ReadinessCheck {
	checks := []ReadinessCheck{{Name: "shutdown", Check: drainCheck}}
	for _, resource := range resources {
		checks = append(checks, ReadinessCheck{Name: resource.Name(), Check: resource.Open})
	}
	return checks
}

func NewHandler(dependencies ProbeDependencies) http.Handler {
	serveMux := http.NewServeMux()
	serveMux.HandleFunc("GET /healthz", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = writer.Write([]byte("ok"))
	})
	serveMux.HandleFunc("GET /readyz", func(writer http.ResponseWriter, request *http.Request) {
		writeReadiness(writer, runChecks(request.Context(), dependencies.Checks, dependencies.CheckTimeout))
	})
	serveMux.Handle("GET /metrics", dependencies.Metrics)
	if dependencies.Profiling {
		mountProfiling(serveMux)
	}
	return serveMux
}

func mountProfiling(serveMux *http.ServeMux) {
	serveMux.HandleFunc("GET /debug/pprof/", pprof.Index)
	serveMux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	serveMux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
}

func runChecks(ctx context.Context, checks []ReadinessCheck, timeout time.Duration) []string {
	var mutex sync.Mutex
	var group sync.WaitGroup
	failed := []string{}
	for _, check := range checks {
		group.Go(func() {
			bounded, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			if err := check.Check(bounded); err != nil {
				mutex.Lock()
				failed = append(failed, check.Name)
				mutex.Unlock()
			}
		})
	}
	group.Wait()
	slices.Sort(failed)
	return failed
}

func writeReadiness(writer http.ResponseWriter, failed []string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	if len(failed) > 0 {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(writer).Encode(readinessReport{Failed: failed})
}
