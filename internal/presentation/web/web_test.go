package web

import (
	"context"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

const (
	validSession = "sealed-session"
	validCSRF    = "csrf-1"
)

var (
	errBroken   = errors.New("broken")
	testInstant = time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC)
)

type outageError struct{}

func (outageError) Error() string     { return "store down" }
func (outageError) Unavailable() bool { return true }

type sessionStore struct {
	revoked   map[string]bool
	role      string
	failure   error
	revokeErr error
	logoutErr error
}

func newSessionStore() *sessionStore {
	return &sessionStore{revoked: map[string]bool{}, role: "owner"}
}

func (s *sessionStore) AuthenticateSession(_ context.Context, value string) (authentication.SessionPrincipal, error) {
	if s.failure != nil {
		return authentication.SessionPrincipal{}, s.failure
	}
	if value != validSession || s.revoked[value] {
		return authentication.SessionPrincipal{}, signin.ErrSessionRevoked
	}
	principal := authentication.Principal{TenantID: "t-1", UserID: "u-1", Email: "ada@example.com", Role: s.role}
	return authentication.SessionPrincipal{Principal: principal, CSRFToken: validCSRF}, nil
}

func (s *sessionStore) StartLogin() (signin.LoginStart, error) {
	return signin.LoginStart{AuthorizationURL: "https://id.example.com/authorize?state=s", LoginCookie: "sealed-login"}, s.failure
}

func (s *sessionStore) OpenSession(_ context.Context, value string) (signin.Session, error) {
	if value != validSession || s.revoked[value] {
		return signin.Session{}, signin.ErrSessionRevoked
	}
	return signin.Session{SessionID: value, CSRFToken: validCSRF}, nil
}

func (s *sessionStore) RevokeSession(_ context.Context, session signin.Session) error {
	if s.revokeErr != nil {
		return s.revokeErr
	}
	s.revoked[session.SessionID] = true
	return nil
}

func (s *sessionStore) BuildLogoutURL(signin.Session) (string, error) {
	return "https://id.example.com/logout", s.logoutErr
}

type fakeCompleter struct {
	input   authentication.LoginInput
	failure error
}

func (f *fakeCompleter) CompleteLogin(_ context.Context, input authentication.LoginInput) (string, error) {
	f.input = input
	if input.State != "s" {
		return "", fmt.Errorf("finishing: %w", signin.ErrInvalidLogin)
	}
	return validSession, f.failure
}

type fixedIDs struct{}

func (fixedIDs) GenerateID() string { return "generated-id" }

type fakeServices struct {
	watch     catalog.WatchOutput
	signals   []insight.SignalView
	points    []insight.PointOutput
	requester actor.Actor
	trended   insight.TrendInput
	searched  insight.SearchInput
	failures  map[string]error
}

func (f *fakeServices) FindWatch(_ context.Context, requester actor.Actor, _ string) (catalog.WatchOutput, error) {
	f.requester = requester
	return f.watch, f.failures["find"]
}

func (f *fakeServices) ListWatches(context.Context, actor.Actor, catalog.PageInput) (catalog.WatchPage, error) {
	return catalog.WatchPage{Watches: []catalog.WatchOutput{f.watch}, NextCursor: "c2"}, f.failures["watches"]
}

func (f *fakeServices) Search(_ context.Context, _ actor.Actor, input insight.SearchInput) (insight.SearchPage, error) {
	f.searched = input
	return insight.SearchPage{Signals: f.signals, NextCursor: "n2"}, f.failures["search"]
}

func (f *fakeServices) ReadTrend(_ context.Context, _ actor.Actor, input insight.TrendInput) ([]insight.PointOutput, error) {
	f.trended = input
	return f.points, f.failures["trend"]
}

func (f *fakeServices) ListRules(context.Context, actor.Actor, rulebook.PageInput) (rulebook.RulePage, error) {
	return rulebook.RulePage{Rules: []rulebook.RuleOutput{{ID: "r-1", WatchID: "w-1", Kind: "match", Destination: "https://hooks.example.com"}}}, f.failures["rules"]
}

func (f *fakeServices) ListKeys(context.Context, actor.Actor, access.PageInput) (access.KeyPage, error) {
	keys := []access.KeyOutput{{ID: "k-1", Name: "ci", CreatedAt: testInstant}, {ID: "k-2", Name: "old", LastUsedAt: testInstant, RevokedAt: testInstant}}
	return access.KeyPage{Keys: keys}, f.failures["keys"]
}

func (f *fakeServices) ListMembers(context.Context, actor.Actor, membership.PageInput) (membership.MemberPage, error) {
	return membership.MemberPage{Members: []membership.MemberOutput{{Email: "ada@example.com", Role: "owner", Status: "active"}}}, f.failures["members"]
}

func (f *fakeServices) ListTargets(context.Context, actor.Actor, discovery.TargetFilter) ([]target.Target, error) {
	failing, _ := target.RestoreTarget(target.Snapshot{
		Format: target.FormatLever, Reference: "acme", Origin: target.OriginDiscovered, State: target.StateActive,
		Health: target.Health{ConsecutiveFailures: 3, LastSuccessAt: testInstant},
	})
	resting, _ := target.RestoreTarget(target.Snapshot{Format: target.FormatAshby, Reference: "beta", Origin: target.OriginConfigured, State: target.StatePaused})
	waiting, _ := target.RestoreTarget(target.Snapshot{Format: target.FormatAshby, Reference: "gamma", Origin: target.OriginProbed, State: target.StateCandidate})
	return []target.Target{failing, resting, waiting}, f.failures["targets"]
}

type webRig struct {
	sessions *sessionStore
	services *fakeServices
	pages    *Pages
	login    *LoginHandler
	logins   *fakeCompleter
}

func newWebRig() *webRig {
	sessions := newSessionStore()
	services := &fakeServices{
		watch:    catalog.WatchOutput{ID: "w-1", Name: "Go", Query: "golang", Sources: []string{"bluesky", "hackernews"}, IsEnabled: true},
		signals:  []insight.SignalView{{ID: "s-1", Source: "bluesky", Text: "hello", Topics: []string{"go"}, Sentiment: "positive", IsJobPosting: true, URL: "https://bsky.app/x", PublishedAt: testInstant}},
		points:   []insight.PointOutput{{Start: testInstant, Count: 1}, {Start: testInstant.Add(time.Hour), Count: 3}},
		failures: map[string]error{},
	}
	pages := NewPages(PageDependencies{
		Sessions: sessions, Watches: services, Signals: services, Rules: services, Keys: services, Members: services, Targets: services,
		IDs: fixedIDs{}, Assets: loadStaticFiles(),
	})
	logins := &fakeCompleter{}
	return &webRig{sessions: sessions, services: services, pages: pages, login: NewLoginHandler(sessions, logins, fixedIDs{}, 8*time.Hour), logins: logins}
}

func pageRequest(method, target string, cookies ...*http.Cookie) *http.Request {
	request := httptest.NewRequest(method, target, nil)
	for _, cookie := range cookies {
		request.AddCookie(cookie)
	}
	return request
}

func sessionCookie() *http.Cookie {
	return &http.Cookie{Name: sessionCookieName, Value: validSession}
}

func serve(handler http.Handler, request *http.Request) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func findCookie(response *httptest.ResponseRecorder, name string) *http.Cookie {
	for _, cookie := range response.Result().Cookies() {
		if cookie.Name == name {
			return cookie
		}
	}
	return nil
}

func TestPages_ServeHTTP_RequiresSession(t *testing.T) {
	rig := newWebRig()
	for _, cookies := range [][]*http.Cookie{nil, {{Name: sessionCookieName, Value: "forged"}}} {
		response := serve(rig.pages, pageRequest(http.MethodGet, "/watches", cookies...))
		if response.Code != http.StatusSeeOther || response.Header().Get("Location") != loginPath {
			t.Fatalf("cookies %v: %d %v", cookies, response.Code, response.Header())
		}
	}
	rig.sessions.failure = fmt.Errorf("opening: %w", outageError{})
	if response := serve(rig.pages, pageRequest(http.MethodGet, "/watches", sessionCookie())); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("outage = %d", response.Code)
	}
}

func TestPages_ServeHTTP_EveryPage(t *testing.T) {
	rig := newWebRig()
	for _, target := range []string{"/", "/?watch_id=w-1", "/watches", "/watches/w-1", "/watches/w-1?window=6h", "/search?q=go", "/alerts", "/settings", "/targets"} {
		response := serve(rig.pages, pageRequest(http.MethodGet, target, sessionCookie()))
		body := response.Body.String()
		if response.Code != http.StatusOK || !strings.Contains(body, `<meta name="csrf-token" content="csrf-1">`) || !strings.Contains(body, `name="csrf_token" value="csrf-1"`) {
			t.Fatalf("%s = %d %s", target, response.Code, body)
		}
		if response.Header().Get("Cache-Control") != "no-store" || !strings.Contains(body, "Reading works without JavaScript") {
			t.Fatalf("%s headers %v", target, response.Header())
		}
	}
	if rig.services.trended != (insight.TrendInput{WatchID: "w-1", Window: "6h"}) || rig.services.searched.Query != "go" {
		t.Fatalf("trend %+v, search %+v", rig.services.trended, rig.services.searched)
	}
}

func TestPages_ServeHTTP_DefaultsAndActor(t *testing.T) {
	rig := newWebRig()
	serve(rig.pages, pageRequest(http.MethodGet, "/watches/w-1", sessionCookie()))
	if rig.services.trended.Window != trend.WindowDay || rig.services.requester.RequestID() != "generated-id" {
		t.Fatalf("window %q, request id %q", rig.services.trended.Window, rig.services.requester.RequestID())
	}
	request := pageRequest(http.MethodGet, "/watches/w-1", sessionCookie())
	request.Header.Set(requestIDHeader, "req-9")
	request.RemoteAddr = "not-an-address"
	serve(rig.pages, request)
	if rig.services.requester.RequestID() != "req-9" || rig.services.requester.ClientAddress().IsValid() {
		t.Fatalf("request id %q, address %v", rig.services.requester.RequestID(), rig.services.requester.ClientAddress())
	}
	serve(rig.pages, pageRequest(http.MethodGet, "/", sessionCookie()))
	if rig.services.searched.Filters.WatchID != "w-1" {
		t.Fatalf("feed watch = %q", rig.services.searched.Filters.WatchID)
	}
	rig.sessions.role = "emperor"
	if response := serve(rig.pages, pageRequest(http.MethodGet, "/", sessionCookie())); response.Code != http.StatusInternalServerError {
		t.Fatalf("invalid role = %d", response.Code)
	}
}

func TestPages_ServeHTTP_ServiceFailures(t *testing.T) {
	cases := []struct {
		failure string
		err     error
		target  string
		status  int
	}{
		{"watches", catalog.ErrForbidden, "/", http.StatusForbidden},
		{"search", insight.ErrInvalidPeriod, "/", http.StatusBadRequest},
		{"find", catalog.ErrWatchNotFound, "/watches/w-9", http.StatusNotFound},
		{"trend", trend.ErrInvalidWindow, "/watches/w-1?window=2y", http.StatusBadRequest},
		{"search", outageError{}, "/search", http.StatusServiceUnavailable},
		{"rules", signin.ErrProviderUnavailable, "/alerts", http.StatusServiceUnavailable},
		{"keys", access.ErrForbidden, "/settings", http.StatusForbidden},
		{"members", errBroken, "/settings", http.StatusInternalServerError},
		{"targets", discovery.ErrForbidden, "/targets", http.StatusForbidden},
		{"search", insight.ErrInvalidStatus, "/watches/w-1?status=archived", http.StatusBadRequest},
	}
	for _, testCase := range cases {
		rig := newWebRig()
		rig.services.failures[testCase.failure] = testCase.err
		if response := serve(rig.pages, pageRequest(http.MethodGet, testCase.target, sessionCookie())); response.Code != testCase.status {
			t.Fatalf("%s %s = %d, want %d", testCase.failure, testCase.target, response.Code, testCase.status)
		}
	}
}

func TestPages_ServeHTTP_WatchTriage(t *testing.T) {
	rig := newWebRig()
	rig.services.signals[0].Status = "new"
	body := serve(rig.pages, pageRequest(http.MethodGet, "/watches/w-1", sessionCookie())).Body.String()
	if rig.services.searched.Filters != (insight.SignalFilters{WatchID: "w-1", Status: "new"}) {
		t.Fatalf("filters = %+v", rig.services.searched.Filters)
	}
	for _, expected := range []string{`data-api="/v1/signals/s-1" data-method="PATCH"`, `value="dismissed"`, `/v1/watches/w-1/export?format=csv`, `href="/watches/w-1?status=done"`} {
		if !strings.Contains(body, expected) {
			t.Fatalf("watch page lacks %s", expected)
		}
	}
	rig.services.signals[0].Status = "done"
	body = serve(rig.pages, pageRequest(http.MethodGet, "/watches/w-1?status=done", sessionCookie())).Body.String()
	if rig.services.searched.Filters.Status != "done" || strings.Contains(body, `value="dismissed"`) {
		t.Fatalf("done filter = %+v", rig.services.searched.Filters)
	}
	rig.services.signals = nil
	if body := serve(rig.pages, pageRequest(http.MethodGet, "/watches/w-1?status=withdrawn", sessionCookie())).Body.String(); !strings.Contains(body, "Nothing withdrawn.") {
		t.Fatal("empty status list not rendered")
	}
}

func TestPages_ServeHTTP_TargetsFailingAndCounted(t *testing.T) {
	body := serve(newWebRig().pages, pageRequest(http.MethodGet, "/targets", sessionCookie())).Body.String()
	for _, expected := range []string{"candidate 1 · active 1 · rejected 0 · paused 1", `<tr class="failing">`, `data-api="/v1/targets/lever/acme"`, `value="paused"`, `value="active"`, "never", `datetime="2026-03-14T12:00:00Z"`} {
		if !strings.Contains(body, expected) {
			t.Fatalf("targets page lacks %s", expected)
		}
	}
}

func TestPages_ServeHTTP_EscapesSignalText(t *testing.T) {
	rig := newWebRig()
	rig.services.signals[0].Text = "<script>alert(1)</script>"
	rig.services.signals[0].URL = "javascript:alert(1)"
	body := serve(rig.pages, pageRequest(http.MethodGet, "/search?q=x", sessionCookie())).Body.String()
	if !strings.Contains(body, "&lt;script&gt;alert(1)&lt;/script&gt;") || strings.Contains(body, "<script>alert") || strings.Contains(body, `href="javascript:`) {
		t.Fatalf("body = %s", body)
	}
}

func TestPages_ServeHTTP_NoInlineScript(t *testing.T) {
	rig := newWebRig()
	inlineScript := regexp.MustCompile(`<script(?:\s[^>]*)?>`)
	for _, target := range []string{"/", "/watches", "/watches/w-1", "/search", "/alerts", "/settings"} {
		body := serve(rig.pages, pageRequest(http.MethodGet, target, sessionCookie())).Body.String()
		for _, tag := range inlineScript.FindAllString(body, -1) {
			if !strings.Contains(tag, `src="/static/`) {
				t.Fatalf("%s has inline script %s", target, tag)
			}
		}
		if strings.Contains(body, "style=") || strings.Contains(body, "<style") || strings.Contains(body, "://cdn") {
			t.Fatalf("%s has inline style or external host", target)
		}
	}
}

func TestPages_Render_TemplateFailure(t *testing.T) {
	rig := newWebRig()
	response := httptest.NewRecorder()
	rig.pages.render(response, "watches.html", pageView{Data: 42})
	if response.Code != http.StatusInternalServerError || response.Header().Get("Content-Type") == "text/html; charset=utf-8" {
		t.Fatalf("render failure = %d %v", response.Code, response.Header())
	}
}

func TestLoginHandler_StartLogin_SetsLoginCookie(t *testing.T) {
	rig := newWebRig()
	response := serve(http.HandlerFunc(rig.login.StartLogin), pageRequest(http.MethodGet, loginPath))
	cookie := findCookie(response, loginCookieName)
	if response.Code != http.StatusFound || response.Header().Get("Location") != "https://id.example.com/authorize?state=s" {
		t.Fatalf("start = %d %v", response.Code, response.Header())
	}
	if cookie == nil || cookie.Value != "sealed-login" || !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteLaxMode || cookie.MaxAge != 600 || cookie.Path != "/auth" {
		t.Fatalf("login cookie = %+v", cookie)
	}
	rig.sessions.failure = signin.ErrProviderUnavailable
	if response := serve(http.HandlerFunc(rig.login.StartLogin), pageRequest(http.MethodGet, loginPath)); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("provider down = %d", response.Code)
	}
}

func TestLoginHandler_FinishLogin_SetsSession(t *testing.T) {
	rig := newWebRig()
	request := pageRequest(http.MethodGet, "/auth/callback?code=c&state=s", &http.Cookie{Name: loginCookieName, Value: "sealed-login"})
	request.Header.Set(requestIDHeader, "req-1")
	response := serve(http.HandlerFunc(rig.login.FinishLogin), request)
	session := findCookie(response, sessionCookieName)
	if response.Code != http.StatusSeeOther || response.Header().Get("Location") != "/" {
		t.Fatalf("finish = %d %v", response.Code, response.Header())
	}
	if session == nil || session.Value != validSession || !session.Secure || !session.HttpOnly || session.SameSite != http.SameSiteLaxMode || session.MaxAge != 28800 || session.Path != "/" {
		t.Fatalf("session cookie = %+v", session)
	}
	if login := findCookie(response, loginCookieName); login == nil || login.MaxAge >= 0 {
		t.Fatalf("login cookie not cleared: %+v", login)
	}
	if rig.logins.input.Code != "c" || rig.logins.input.LoginCookie != "sealed-login" || rig.logins.input.RequestID != "req-1" || !rig.logins.input.ClientAddress.IsValid() {
		t.Fatalf("login input = %+v", rig.logins.input)
	}
}

func TestLoginHandler_FinishLogin_BadState(t *testing.T) {
	rig := newWebRig()
	cases := []struct {
		request *http.Request
		failure error
		status  int
	}{
		{pageRequest(http.MethodGet, "/auth/callback?code=c&state=forged", &http.Cookie{Name: loginCookieName, Value: "sealed-login"}), nil, http.StatusBadRequest},
		{pageRequest(http.MethodGet, "/auth/callback?code=c&state=s", &http.Cookie{Name: loginCookieName, Value: "l"}), membership.ErrForbidden, http.StatusForbidden},
		{pageRequest(http.MethodGet, "/auth/callback?code=c&state=s", &http.Cookie{Name: loginCookieName, Value: "l"}), signin.ErrProviderUnavailable, http.StatusServiceUnavailable},
	}
	for index, testCase := range cases {
		rig.logins.failure = testCase.failure
		response := serve(http.HandlerFunc(rig.login.FinishLogin), testCase.request)
		if response.Code != testCase.status || findCookie(response, sessionCookieName) != nil {
			t.Fatalf("case %d = %d, cookies %v", index, response.Code, response.Result().Cookies())
		}
	}
	if rig.logins.input.RequestID != "generated-id" {
		t.Fatalf("request id = %q", rig.logins.input.RequestID)
	}
}

func TestLoginHandler_FinishLogin_ExpiredLoginRestarts(t *testing.T) {
	rig := newWebRig()
	response := serve(http.HandlerFunc(rig.login.FinishLogin), pageRequest(http.MethodGet, "/auth/callback?code=c&state=s"))
	if response.Code != http.StatusSeeOther || response.Header().Get("Location") != loginPath || findCookie(response, sessionCookieName) != nil {
		t.Fatalf("status = %d, location = %q", response.Code, response.Header().Get("Location"))
	}
}

func TestLoginHandler_Logout_RequiresCSRF(t *testing.T) {
	rig := newWebRig()
	for _, token := range []string{"", "wrong"} {
		request := httptest.NewRequest(http.MethodPost, "/auth/logout", strings.NewReader(url.Values{csrfFieldName: {token}}.Encode()))
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		request.AddCookie(sessionCookie())
		if response := serve(http.HandlerFunc(rig.login.Logout), request); response.Code != http.StatusForbidden || rig.sessions.revoked[validSession] {
			t.Fatalf("token %q = %d", token, response.Code)
		}
	}
}

func TestLoginHandler_Logout_RevokesSession(t *testing.T) {
	rig := newWebRig()
	request := httptest.NewRequest(http.MethodPost, "/auth/logout", strings.NewReader(url.Values{csrfFieldName: {validCSRF}}.Encode()))
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.AddCookie(sessionCookie())
	response := serve(http.HandlerFunc(rig.login.Logout), request)
	if response.Code != http.StatusSeeOther || response.Header().Get("Location") != "https://id.example.com/logout" || !rig.sessions.revoked[validSession] {
		t.Fatalf("logout = %d %v", response.Code, response.Header())
	}
	if cleared := findCookie(response, sessionCookieName); cleared == nil || cleared.MaxAge >= 0 {
		t.Fatalf("session cookie not cleared: %+v", cleared)
	}
	if next := serve(rig.pages, pageRequest(http.MethodGet, "/watches", sessionCookie())); next.Code != http.StatusSeeOther || next.Header().Get("Location") != loginPath {
		t.Fatalf("old cookie = %d", next.Code)
	}
	if again := serve(http.HandlerFunc(rig.login.Logout), pageRequest(http.MethodPost, "/auth/logout", sessionCookie())); again.Code != http.StatusSeeOther || again.Header().Get("Location") != loginPath {
		t.Fatalf("logout with revoked cookie = %d", again.Code)
	}
}

func TestLoginHandler_Logout_Failures(t *testing.T) {
	rig := newWebRig()
	if response := serve(http.HandlerFunc(rig.login.Logout), pageRequest(http.MethodPost, "/auth/logout")); response.Code != http.StatusSeeOther || response.Header().Get("Location") != loginPath {
		t.Fatalf("no cookie = %d", response.Code)
	}
	headerRequest := func() *http.Request {
		request := pageRequest(http.MethodPost, "/auth/logout", sessionCookie())
		request.Header.Set(csrfHeaderName, validCSRF)
		return request
	}
	rig.sessions.revokeErr = outageError{}
	if response := serve(http.HandlerFunc(rig.login.Logout), headerRequest()); response.Code != http.StatusServiceUnavailable {
		t.Fatalf("revoke outage = %d", response.Code)
	}
	rig.sessions.revokeErr, rig.sessions.logoutErr = nil, errBroken
	if response := serve(http.HandlerFunc(rig.login.Logout), headerRequest()); response.Code != http.StatusSeeOther || response.Header().Get("Location") != loginPath {
		t.Fatalf("logout url failure = %d %v", response.Code, response.Header())
	}
}

func TestBuildTrendChart_Cases(t *testing.T) {
	if empty := string(BuildTrendChart(nil, 640, 200)); !strings.Contains(empty, "No signals in this window yet.") || strings.Contains(empty, "<svg") {
		t.Fatalf("empty chart = %s", empty)
	}
	points := make([]insight.PointOutput, 60)
	for index := range points {
		points[index] = insight.PointOutput{Start: testInstant.Add(time.Duration(index) * time.Minute), Count: int64(index)}
	}
	full := string(BuildTrendChart(points, 640, 200))
	if pairs := strings.Fields(regexp.MustCompile(`points="([^"]*)"`).FindStringSubmatch(full)[1]); len(pairs) != 60 || pairs[0] != "24.0,176.0" || pairs[59] != "616.0,24.0" {
		t.Fatalf("polyline = %v", pairs)
	}
	if !strings.Contains(full, ">59</text>") || !strings.Contains(full, ">12:00</text>") || !strings.Contains(full, ">12:59</text>") {
		t.Fatalf("labels missing: %s", full)
	}
	flat := string(BuildTrendChart([]insight.PointOutput{{Start: testInstant}, {Start: testInstant}, {Start: testInstant}}, 640, 200))
	if !strings.Contains(flat, `points="24.0,176.0 320.0,176.0 616.0,176.0"`) {
		t.Fatalf("flat chart = %s", flat)
	}
	if single := string(BuildTrendChart([]insight.PointOutput{{Start: testInstant, Count: 2}}, 640, 200)); !strings.Contains(single, `points="24.0,24.0"`) {
		t.Fatalf("single point = %s", single)
	}
	var _ template.HTML = BuildTrendChart(nil, 1, 1)
}

func TestStaticFiles_ServeHTTP_HashedNames(t *testing.T) {
	static, err := NewStaticFiles()
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	current := static.ResolvePath("app.css")
	if !regexp.MustCompile(`^/static/app\.[0-9a-f]{12}\.css$`).MatchString(current) {
		t.Fatalf("hashed path = %s", current)
	}
	response := serve(static, pageRequest(http.MethodGet, current))
	content, _ := fs.ReadFile(embedded, "static/app.css")
	if response.Code != http.StatusOK || response.Header().Get("Cache-Control") != "public, max-age=31536000, immutable" || response.Body.String() != string(content) {
		t.Fatalf("current = %d %v", response.Code, response.Header())
	}
	if response.Header().Get("Content-Type") != "text/css; charset=utf-8" {
		t.Fatalf("content type = %s", response.Header().Get("Content-Type"))
	}
	if script := serve(static, pageRequest(http.MethodGet, static.ResolvePath("feed.js"))); script.Header().Get("Content-Type") != "text/javascript; charset=utf-8" {
		t.Fatalf("script type = %s", script.Header().Get("Content-Type"))
	}
	for _, stale := range []string{"/static/app.000000000000.css", "/static/app.css"} {
		if response := serve(static, pageRequest(http.MethodGet, stale)); response.Code != http.StatusNotFound {
			t.Fatalf("%s = %d", stale, response.Code)
		}
	}
	if missing := static.ResolvePath("nope.css"); missing != "/static/missing" {
		t.Fatalf("unknown asset = %s", missing)
	}
}

func loadStaticFiles() *StaticFiles {
	static, err := NewStaticFiles()
	if err != nil {
		panic(err)
	}
	return static
}

func TestNewStaticFiles_LoadsEveryAsset(t *testing.T) {
	static, err := NewStaticFiles()
	if err != nil || len(static.files) != 4 {
		t.Fatalf("files = %d, error = %v", len(static.files), err)
	}
}
