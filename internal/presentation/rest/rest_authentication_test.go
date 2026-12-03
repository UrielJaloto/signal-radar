package rest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
)

type actorProbe struct {
	actors []actor.Actor
}

func (p *actorProbe) handler() http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		p.actors = append(p.actors, readActor(request.Context()))
		writer.WriteHeader(http.StatusNoContent)
	})
}

func authenticatedRequest(method, header, value string) *http.Request {
	request := httptest.NewRequest(method, "/v1/watches", nil)
	request.Header.Set("X-Request-ID", "request-0001")
	if header == "Cookie" {
		request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: value})
		return request
	}
	if header != "" {
		request.Header.Set(header, value)
	}
	return request
}

func TestAuthenticate_Cases(t *testing.T) {
	rig := newTestRig()
	rig.authenticator.bearer = map[string]authentication.Principal{"good": {TenantID: "t-1", UserID: "u-1", Role: "editor"}}
	rig.authenticator.keys = map[string]authentication.Principal{"rk_good": {TenantID: "t-1", APIKeyID: "k-1", Scopes: []string{"watches:read"}}}
	rig.authenticator.sessions = map[string]authentication.SessionPrincipal{"sealed": {Principal: authentication.Principal{TenantID: "t-1", UserID: "u-2", Role: "viewer"}, CSRFToken: "csrf-1"}}
	probe := &actorProbe{}
	handler := rig.router.assignRequestID(rig.router.authenticate(probe.handler()))
	cases := []struct {
		name    string
		request *http.Request
		status  int
	}{
		{"no header", authenticatedRequest(http.MethodGet, "", ""), http.StatusUnauthorized},
		{"bad bearer", authenticatedRequest(http.MethodGet, "Authorization", "Bearer wrong"), http.StatusUnauthorized},
		{"valid bearer", authenticatedRequest(http.MethodGet, "Authorization", "Bearer good"), http.StatusNoContent},
		{"valid api key", authenticatedRequest(http.MethodGet, "Authorization", "ApiKey rk_good"), http.StatusNoContent},
		{"revoked key", authenticatedRequest(http.MethodGet, "Authorization", "ApiKey rk_revoked"), http.StatusUnauthorized},
		{"cookie without csrf on post", authenticatedRequest(http.MethodPost, "Cookie", "sealed"), http.StatusForbidden},
	}
	for index, testCase := range cases {
		response := serve(handler, testCase.request)
		if response.Code != testCase.status {
			t.Fatalf("%s: status = %d", testCase.name, response.Code)
		}
		if testCase.status == http.StatusUnauthorized && response.Header().Get("WWW-Authenticate") != `Bearer realm="radar", ApiKey` {
			t.Fatalf("%s: WWW-Authenticate = %q", testCase.name, response.Header().Get("WWW-Authenticate"))
		}
		if wantCalls := min(index, len(cases)); index > 0 && rig.authenticator.count() != wantCalls {
			t.Fatalf("%s: authenticator calls = %d, want %d", testCase.name, rig.authenticator.count(), wantCalls)
		}
	}
	if len(probe.actors) != 2 || probe.actors[0].UserID() != "u-1" || probe.actors[0].RequestID() != "request-0001" || !probe.actors[1].IsAPIKey() {
		t.Fatalf("actors = %+v", probe.actors)
	}
}

func TestAuthenticate_Session(t *testing.T) {
	rig := newTestRig()
	rig.authenticator.sessions = map[string]authentication.SessionPrincipal{"sealed": {Principal: authentication.Principal{TenantID: "t-1", UserID: "u-2", Role: "viewer"}, CSRFToken: "csrf-1"}}
	probe := &actorProbe{}
	handler := rig.router.assignRequestID(rig.router.authenticate(probe.handler()))
	withToken := authenticatedRequest(http.MethodPost, "Cookie", "sealed")
	withToken.Header.Set(csrfHeaderName, "csrf-1")
	if response := serve(handler, withToken); response.Code != http.StatusNoContent {
		t.Fatalf("post with csrf = %d", response.Code)
	}
	if response := serve(handler, authenticatedRequest(http.MethodGet, "Cookie", "sealed")); response.Code != http.StatusNoContent {
		t.Fatalf("get without csrf = %d", response.Code)
	}
	if response := serve(handler, authenticatedRequest(http.MethodGet, "Cookie", "forged")); response.Code != http.StatusUnauthorized {
		t.Fatalf("forged session = %d", response.Code)
	}
}

func TestAuthenticate_UnknownMemberAndBadPrincipal(t *testing.T) {
	rig := newTestRig()
	rig.authenticator.failure = membership.ErrMemberNotFound
	rig.authenticator.bearer = map[string]authentication.Principal{"incomplete": {TenantID: "t-1"}}
	handler := rig.router.assignRequestID(rig.router.authenticate(http.NotFoundHandler()))
	if response := serve(handler, authenticatedRequest(http.MethodGet, "Authorization", "Bearer newcomer")); response.Code != http.StatusUnauthorized {
		t.Fatalf("unknown member = %d", response.Code)
	}
	if response := serve(handler, authenticatedRequest(http.MethodGet, "Authorization", "Bearer incomplete")); response.Code != http.StatusInternalServerError {
		t.Fatalf("incomplete principal = %d", response.Code)
	}
}

func TestRecordKeyUse_Cases(t *testing.T) {
	rig := newTestRig()
	route := &capturedRequest{}
	handler := rig.router.recordKeyUse(route.handler(http.StatusOK, ""))
	serve(handler, withActor(httptest.NewRequest(http.MethodGet, "/v1/watches", nil), keyActor(t)))
	if len(rig.keyUses.inputs) != 1 || rig.keyUses.inputs[0] != (access.KeyUseInput{TenantID: "t-1", KeyID: "k-1"}) {
		t.Fatalf("inputs = %+v", rig.keyUses.inputs)
	}
	serve(handler, withActor(httptest.NewRequest(http.MethodGet, "/v1/watches", nil), userActor(t)))
	if len(rig.keyUses.inputs) != 1 {
		t.Fatalf("user actor recorded: %+v", rig.keyUses.inputs)
	}
	rig.keyUses.failure = errors.New("database down")
	serve(handler, withActor(httptest.NewRequest(http.MethodGet, "/v1/watches", nil), keyActor(t)))
	if route.count() != 3 || !strings.Contains(rig.logs.String(), "recording key use failed") {
		t.Fatalf("route calls = %d, logs = %s", route.count(), rig.logs.String())
	}
}

func TestNewRouter_EveryRouteAuthenticated(t *testing.T) {
	rig := newTestRig()
	var patterns []string
	rig.router.dependencies.WrapRoute = func(pattern string, handler http.Handler) http.Handler {
		patterns = append(patterns, pattern)
		return handler
	}
	handler := rig.newHandler()
	walked := 0
	for _, pattern := range patterns {
		method, path, hasMethod := strings.Cut(pattern, " ")
		if !hasMethod || pattern == livePattern || !strings.HasPrefix(path, "/v1/") {
			continue
		}
		walked++
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(method, concretePath(path), strings.NewReader("{}")))
		if recorder.Code != http.StatusUnauthorized {
			t.Errorf("%s answered %d without credentials, want 401", pattern, recorder.Code)
		}
	}
	if walked == 0 {
		t.Fatal("no /v1 route was registered")
	}
}

func concretePath(pattern string) string {
	segments := strings.Split(pattern, "/")
	for index, segment := range segments {
		if strings.HasPrefix(segment, "{") {
			segments[index] = "00000000-0000-0000-0000-000000000001"
		}
	}
	return strings.Join(segments, "/")
}
