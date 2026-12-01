package rest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
)

var testInstant = time.Date(2026, 3, 14, 9, 0, 0, 0, time.UTC)

type fixedClock struct{}

func (fixedClock) Now() time.Time {
	return testInstant
}

type fakeAuthenticator struct {
	mutex    sync.Mutex
	calls    int
	bearer   map[string]authentication.Principal
	keys     map[string]authentication.Principal
	sessions map[string]authentication.SessionPrincipal
	failure  error
}

func (a *fakeAuthenticator) count() int {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	return a.calls
}

func (a *fakeAuthenticator) record() {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	a.calls++
}

func (a *fakeAuthenticator) AuthenticateBearer(_ context.Context, token string) (authentication.Principal, error) {
	a.record()
	if principal, isFound := a.bearer[token]; isFound {
		return principal, nil
	}
	return authentication.Principal{}, a.failure
}

func (a *fakeAuthenticator) AuthenticateKey(_ context.Context, token string) (authentication.Principal, error) {
	a.record()
	if principal, isFound := a.keys[token]; isFound {
		return principal, nil
	}
	return authentication.Principal{}, access.ErrInvalidCredentials
}

func (a *fakeAuthenticator) AuthenticateSession(_ context.Context, value string) (authentication.SessionPrincipal, error) {
	a.record()
	if session, isFound := a.sessions[value]; isFound {
		return session, nil
	}
	return authentication.SessionPrincipal{}, access.ErrInvalidCredentials
}

type fakeLimiter struct {
	mutex      sync.Mutex
	keys       []string
	isDenied   bool
	retryAfter time.Duration
	failure    error
}

func (l *fakeLimiter) TakeToken(_ context.Context, key string) (bool, time.Duration, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.keys = append(l.keys, key)
	return !l.isDenied, l.retryAfter, l.failure
}

func (l *fakeLimiter) takenKeys() []string {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]string(nil), l.keys...)
}

type fakeKeyUses struct {
	inputs  []access.KeyUseInput
	failure error
}

func (k *fakeKeyUses) RecordKeyUse(_ context.Context, input access.KeyUseInput) error {
	k.inputs = append(k.inputs, input)
	return k.failure
}

type storedOutcome struct {
	fingerprint string
	snapshot    []byte
}

type fakeIdempotency struct {
	mutex  sync.Mutex
	stored map[string]storedOutcome
	inputs []idempotency.ExecuteInput
}

func (f *fakeIdempotency) Execute(ctx context.Context, input idempotency.ExecuteInput, work func(context.Context) ([]byte, error)) (idempotency.Outcome, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.inputs = append(f.inputs, input)
	id := input.TenantID + "|" + input.Scope + "|" + input.Key
	if previous, isFound := f.stored[id]; isFound {
		if previous.fingerprint != input.Fingerprint {
			return idempotency.Outcome{}, idempotency.ErrKeyReused
		}
		return idempotency.Outcome{Snapshot: previous.snapshot, IsReplay: true}, nil
	}
	snapshot, err := work(ctx)
	if err != nil {
		return idempotency.Outcome{}, err
	}
	f.stored[id] = storedOutcome{fingerprint: input.Fingerprint, snapshot: snapshot}
	return idempotency.Outcome{Snapshot: snapshot}, nil
}

type testRig struct {
	router        *router
	authenticator *fakeAuthenticator
	limiter       *fakeLimiter
	loginLimiter  *fakeLimiter
	keyUses       *fakeKeyUses
	idempotency   *fakeIdempotency
	logs          *bytes.Buffer
}

func newTestRig() testRig {
	rig := testRig{
		authenticator: &fakeAuthenticator{failure: access.ErrInvalidCredentials}, limiter: &fakeLimiter{}, loginLimiter: &fakeLimiter{},
		keyUses: &fakeKeyUses{}, idempotency: &fakeIdempotency{stored: map[string]storedOutcome{}}, logs: &bytes.Buffer{},
	}
	rig.router = &router{dependencies: RouterDependencies{
		Guards: GuardDependencies{Authenticator: rig.authenticator, KeyUses: rig.keyUses, Limiter: rig.limiter, LoginLimiter: rig.loginLimiter, Idempotency: rig.idempotency},
		Logger: slog.New(slog.NewTextHandler(rig.logs, nil)), Clock: fixedClock{}, Settings: RouterSettings{RequestTimeout: time.Second},
		Live:      http.NotFoundHandler(),
		Site:      http.NotFoundHandler(),
		WrapRoute: func(_ string, handler http.Handler) http.Handler { return handler },
	}, serveMux: http.NewServeMux(), shedding: make(chan struct{}, sheddingCapacity)}
	return rig
}

func (rig testRig) newHandler() http.Handler {
	dependencies := rig.router.dependencies
	return NewRouter(dependencies)
}

type capturedRequest struct {
	mutex    sync.Mutex
	calls    int
	requests []*http.Request
}

func (c *capturedRequest) handler(status int, body string) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		c.mutex.Lock()
		c.calls++
		c.requests = append(c.requests, request)
		c.mutex.Unlock()
		if body != "" {
			writer.Header().Set("Content-Type", "application/json")
		}
		writer.WriteHeader(status)
		_, _ = io.WriteString(writer, body)
	})
}

func (c *capturedRequest) count() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.calls
}

func serve(handler http.Handler, request *http.Request) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func withActor(request *http.Request, requester actor.Actor) *http.Request {
	return request.WithContext(context.WithValue(request.Context(), actorKey, requester))
}

func userActor(t *testing.T) actor.Actor {
	t.Helper()
	requester, err := actor.NewUserActor(actor.UserInput{TenantID: "t-1", UserID: "u-1", Role: "owner", RequestID: "r-1"})
	if err != nil {
		t.Fatalf("user actor: %v", err)
	}
	return requester
}

func keyActor(t *testing.T) actor.Actor {
	t.Helper()
	requester, err := actor.NewKeyActor(actor.KeyInput{TenantID: "t-1", APIKeyID: "k-1", RequestID: "r-1", Scopes: []string{"watches:read"}})
	if err != nil {
		t.Fatalf("key actor: %v", err)
	}
	return requester
}

func TestNewRouter_LiveRouteAuthenticatesItself(t *testing.T) {
	rig := newTestRig()
	live := &capturedRequest{}
	rig.router.dependencies.Live = live.handler(http.StatusUnauthorized, "")
	response := serve(rig.newHandler(), httptest.NewRequest(http.MethodGet, "/v1/live", nil))
	if response.Code != http.StatusUnauthorized || live.count() != 1 || rig.authenticator.count() != 0 || response.Header().Get("X-Request-ID") == "" {
		t.Fatalf("status = %d, live calls = %d", response.Code, live.count())
	}
	if !strings.Contains(rig.logs.String(), "request served") {
		t.Fatalf("logs = %s", rig.logs.String())
	}
}

func TestNewRouter_LogsTheCauseOfServerErrors(t *testing.T) {
	rig := newTestRig()
	rig.router.dependencies.Site = http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writeError(writer, request, errPlain)
	})
	response := serve(rig.newHandler(), httptest.NewRequest(http.MethodGet, "/", nil))
	logs := rig.logs.String()
	if response.Code != http.StatusInternalServerError || !strings.Contains(logs, "request failed") || !strings.Contains(logs, errPlain.Error()) {
		t.Fatalf("status = %d, logs = %s", response.Code, logs)
	}
	if strings.Contains(response.Body.String(), errPlain.Error()) {
		t.Fatalf("cause leaked to the client: %s", response.Body.String())
	}
}

func TestWriteError_UntrackedRequestStillAnswers(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeError(recorder, httptest.NewRequest(http.MethodGet, "/", nil), errPlain)
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func TestWriteJSON(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeJSON(recorder, http.StatusCreated, map[string]string{"id": "1"})
	if recorder.Code != http.StatusCreated || recorder.Header().Get("Content-Type") != "application/json" || strings.TrimSpace(recorder.Body.String()) != `{"id":"1"}` {
		t.Fatalf("response = %d %v %s", recorder.Code, recorder.Header(), recorder.Body.String())
	}
}

var errPlain = errors.New("plain failure")
