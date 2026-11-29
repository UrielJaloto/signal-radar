package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSetSecurityHeaders_Present(t *testing.T) {
	response := serve(setSecurityHeaders(http.NotFoundHandler()), httptest.NewRequest(http.MethodGet, "/", nil))
	want := map[string]string{
		"Content-Security-Policy":   "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
		"Strict-Transport-Security": "max-age=31536000; includeSubDomains",
		"X-Content-Type-Options":    "nosniff",
		"Referrer-Policy":           "no-referrer",
	}
	for name, value := range want {
		if response.Header().Get(name) != value {
			t.Fatalf("%s = %q", name, response.Header().Get(name))
		}
	}
}

func TestRecoverPanic_WritesProblem(t *testing.T) {
	rig := newTestRig()
	panicking := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })
	request := httptest.NewRequest(http.MethodGet, "/v1/watches", nil)
	request.Header.Set("X-Request-ID", "request-0001")
	response := serve(rig.router.assignRequestID(rig.router.recoverPanic(panicking)), request)
	var body problemBody
	_ = json.Unmarshal(response.Body.Bytes(), &body)
	if response.Code != http.StatusInternalServerError || body.RequestID != "request-0001" || body.Detail != "" {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	if !strings.Contains(rig.logs.String(), "handler panicked") || !strings.Contains(rig.logs.String(), "boom") {
		t.Fatalf("logs = %s", rig.logs.String())
	}
}

func TestAssignRequestID_Cases(t *testing.T) {
	rig := newTestRig()
	seen := make(chan string, 2)
	handler := rig.router.assignRequestID(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		seen <- readRequestID(request.Context())
	}))
	valid := httptest.NewRequest(http.MethodGet, "/", nil)
	valid.Header.Set("X-Request-ID", "abc-12345")
	if response := serve(handler, valid); <-seen != "abc-12345" || response.Header().Get("X-Request-ID") != "abc-12345" {
		t.Fatal("valid id not echoed")
	}
	invalid := httptest.NewRequest(http.MethodGet, "/", nil)
	invalid.Header.Set("X-Request-ID", "bad id!")
	serve(handler, invalid)
	if generated := <-seen; generated == "bad id!" || !requestIDPattern.MatchString(generated) {
		t.Fatalf("generated = %q", generated)
	}
}

func TestResolveClientAddress_Cases(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	untrusted := httptest.NewRequest(http.MethodGet, "/", nil)
	untrusted.RemoteAddr = "203.0.113.7:5000"
	untrusted.Header.Set("X-Forwarded-For", "198.51.100.1")
	if address := resolveClientAddress(untrusted, trusted); address.String() != "203.0.113.7" {
		t.Fatalf("untrusted = %s", address)
	}
	proxied := httptest.NewRequest(http.MethodGet, "/", nil)
	proxied.RemoteAddr = "10.0.0.5:5000"
	proxied.Header.Set("X-Forwarded-For", "198.51.100.1, 10.0.0.9")
	if address := resolveClientAddress(proxied, trusted); address.String() != "198.51.100.1" {
		t.Fatalf("proxied = %s", address)
	}
	proxied.Header.Set("X-Forwarded-For", "garbage")
	if address := resolveClientAddress(proxied, trusted); address.String() != "10.0.0.5" {
		t.Fatalf("garbage header = %s", address)
	}
	proxied.RemoteAddr = "pipe"
	if address := resolveClientAddress(proxied, trusted); address.IsValid() {
		t.Fatalf("unparsable peer = %s", address)
	}
}

func TestShedLoad_Over512(t *testing.T) {
	rig := newTestRig()
	release := make(chan struct{})
	var started sync.WaitGroup
	started.Add(sheddingCapacity)
	blocked := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		started.Done()
		<-release
	})
	handler := rig.router.shedLoad(blocked)
	var finished sync.WaitGroup
	for range sheddingCapacity {
		finished.Add(1)
		go func() {
			defer finished.Done()
			serve(handler, httptest.NewRequest(http.MethodGet, "/v1/watches", nil))
		}()
	}
	started.Wait()
	route := &capturedRequest{}
	response := serve(rig.router.shedLoad(route.handler(http.StatusOK, "")), httptest.NewRequest(http.MethodGet, "/v1/watches", nil))
	if response.Code != http.StatusServiceUnavailable || response.Header().Get("Retry-After") != "1" || route.count() != 0 {
		t.Fatalf("response = %d %v", response.Code, response.Header())
	}
	live := &capturedRequest{}
	serve(rig.router.shedLoad(live.handler(http.StatusOK, "")), httptest.NewRequest(http.MethodGet, "/v1/live", nil))
	if live.count() != 1 {
		t.Fatal("live request was shed")
	}
	close(release)
	finished.Wait()
}

func TestShedLoad_SkipsLive(t *testing.T) {
	rig := newTestRig()
	for range sheddingCapacity {
		rig.router.shedding <- struct{}{}
	}
	live := &capturedRequest{}
	if serve(rig.router.shedLoad(live.handler(http.StatusOK, "")), httptest.NewRequest(http.MethodGet, "/v1/live", nil)); live.count() != 1 {
		t.Fatal("live handler not called")
	}
}

func TestLimitByPrincipal_Exceeded(t *testing.T) {
	rig := newTestRig()
	rig.limiter.isDenied, rig.limiter.retryAfter = true, 1500*time.Millisecond
	route := &capturedRequest{}
	response := serve(rig.router.limitByPrincipal(route.handler(http.StatusOK, "")), withActor(httptest.NewRequest(http.MethodGet, "/v1/watches", nil), keyActor(t)))
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "2" || route.count() != 0 || rig.limiter.takenKeys()[0] != "key:k-1" {
		t.Fatalf("response = %d %v keys %v", response.Code, response.Header(), rig.limiter.takenKeys())
	}
	rig.limiter.isDenied = false
	serve(rig.router.limitByPrincipal(route.handler(http.StatusOK, "")), withActor(httptest.NewRequest(http.MethodGet, "/v1/watches", nil), userActor(t)))
	if keys := rig.limiter.takenKeys(); keys[1] != "user:u-1" || route.count() != 1 {
		t.Fatalf("keys = %v", keys)
	}
	rig.limiter.failure = unavailableFailure{isUnavailable: true}
	if response := serve(rig.router.limitByPrincipal(route.handler(http.StatusOK, "")), withActor(httptest.NewRequest(http.MethodGet, "/", nil), userActor(t))); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("limiter failure = %d", response.Code)
	}
}

func TestLimitByAddress_LoginLimiter(t *testing.T) {
	rig := newTestRig()
	route := &capturedRequest{}
	request := httptest.NewRequest(http.MethodGet, "/auth/login", nil)
	request = request.WithContext(context.WithValue(request.Context(), clientAddressKey, netip.MustParseAddr("203.0.113.7")))
	serve(rig.router.limitByAddress(route.handler(http.StatusOK, "")), request)
	if keys := rig.loginLimiter.takenKeys(); len(keys) != 1 || keys[0] != "ip:203.0.113.7" || len(rig.limiter.takenKeys()) != 0 || route.count() != 1 {
		t.Fatalf("login keys = %v, api keys = %v", keys, rig.limiter.takenKeys())
	}
}

func TestLimitByAddress_BeforeAuthentication(t *testing.T) {
	rig := newTestRig()
	rig.limiter.isDenied = true
	request := httptest.NewRequest(http.MethodGet, "/v1/live", nil)
	request.Header.Set("Authorization", "Bearer wrong")
	response := serve(rig.newHandler(), request)
	if response.Code != http.StatusTooManyRequests || rig.authenticator.count() != 0 {
		t.Fatalf("status = %d, authenticator calls = %d", response.Code, rig.authenticator.count())
	}
}

func TestLimitRequestTime_SkipsLive(t *testing.T) {
	rig := newTestRig()
	deadlines := make(chan bool, 2)
	handler := rig.router.limitRequestTime(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		_, hasDeadline := request.Context().Deadline()
		deadlines <- hasDeadline
	}))
	serve(handler, httptest.NewRequest(http.MethodGet, "/v1/live", nil))
	serve(handler, httptest.NewRequest(http.MethodGet, "/v1/watches", nil))
	if <-deadlines || !<-deadlines {
		t.Fatal("live had a deadline or the api route had none")
	}
}

func TestStatusWriter_Unwrap(t *testing.T) {
	recorder := httptest.NewRecorder()
	if (&statusWriter{ResponseWriter: recorder}).Unwrap() != recorder {
		t.Fatal("unwrap lost the writer")
	}
}
