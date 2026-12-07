//go:build integration

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	sessionCookie = "radar_session"
	publicHost    = "localhost:8080"
)

var (
	csrfPattern   = regexp.MustCompile(`<meta name="csrf-token" content="([^"]+)">`)
	tenantCounter atomic.Int64
	allScopes     = []string{"watches:read", "watches:write", "signals:read", "alerts:read", "alerts:write"}
)

type Tenant struct {
	Email   string
	Session *http.Client
	Jar     *localhostJar
	CSRF    string
	Key     string
	KeyID   string
}

type localhostJar struct {
	jar    *cookiejar.Jar
	mutex  sync.Mutex
	issued map[string]*http.Cookie
}

func newLocalhostJar() *localhostJar {
	jar, _ := cookiejar.New(nil)
	return &localhostJar{jar: jar, issued: map[string]*http.Cookie{}}
}

func (j *localhostJar) SetCookies(target *url.URL, cookies []*http.Cookie) {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	relaxed := make([]*http.Cookie, 0, len(cookies))
	for _, cookie := range cookies {
		j.issued[cookie.Name] = cookie
		copied := *cookie
		copied.Secure = false
		relaxed = append(relaxed, &copied)
	}
	j.jar.SetCookies(target, relaxed)
}

func (j *localhostJar) Cookies(target *url.URL) []*http.Cookie {
	return j.jar.Cookies(target)
}

func (j *localhostJar) Issued(name string) *http.Cookie {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	return j.issued[name]
}

func (s *Stack) NewTenant(t *testing.T) *Tenant {
	t.Helper()
	tenant := s.SignIn(t)
	tenant.KeyID, tenant.Key = tenant.IssueKey(t, allScopes...)
	return tenant
}

func (t *Tenant) IssueKey(tb testing.TB, scopes ...string) (string, string) {
	tb.Helper()
	status, body := t.SessionCall(tb, http.MethodPost, "/v1/api-keys", map[string]any{"name": "e2e", "scopes": scopes}, t.CSRF)
	if status != http.StatusCreated {
		tb.Fatalf("issue api key: %d %s", status, body)
	}
	var issued struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	decodeInto(tb, body, &issued)
	return issued.ID, issued.Token
}

func (t *Tenant) CallWithKey(tb testing.TB, key, method, path string, body any) (int, []byte) {
	tb.Helper()
	request := newJSONRequest(tb, method, path, body)
	request.Header.Set("Authorization", "ApiKey "+key)
	return send(tb, &http.Client{Timeout: 10 * time.Second}, request)
}

type forwardingTransport struct {
	base    http.RoundTripper
	address string
}

func (f forwardingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host != publicHost {
		return f.base.RoundTrip(request)
	}
	forwarded := request.Clone(request.Context())
	forwarded.Header.Set("X-Forwarded-For", f.address)
	return f.base.RoundTrip(forwarded)
}

func newBrowser(jar http.CookieJar) *http.Client {
	sequence := tenantCounter.Add(1)
	address := fmt.Sprintf("203.0.%d.%d", 113+sequence/250, 1+sequence%250)
	transport := forwardingTransport{base: &http.Transport{TLSClientConfig: suite.certificates.clientConfig()}, address: address}
	return &http.Client{Jar: jar, Transport: transport, Timeout: 15 * time.Second}
}

func (s *Stack) SignIn(t *testing.T) *Tenant {
	t.Helper()
	email := s.ID + "-" + strconv.FormatInt(tenantCounter.Add(1), 10) + "@e2e.test"
	password := s.ID + "-Passw0rd!"
	createKeycloakUser(t, email, password)
	jar := newLocalhostJar()
	tenant := &Tenant{Email: email, Jar: jar, Session: newBrowser(jar)}
	loginThroughKeycloak(t, tenant.Session, email, password)
	page, err := tenant.Session.Get(publicURL + "/")
	if err != nil {
		t.Fatalf("dashboard: %v", err)
	}
	match := csrfPattern.FindStringSubmatch(readBody(t, page))
	if match == nil {
		t.Fatalf("dashboard without csrf token: %d", page.StatusCode)
	}
	tenant.CSRF = match[1]
	return tenant
}

func (t *Tenant) SessionCall(tb testing.TB, method, path string, body any, csrf string) (int, []byte) {
	tb.Helper()
	request := newJSONRequest(tb, method, path, body)
	if csrf != "" {
		request.Header.Set("X-CSRF-Token", csrf)
	}
	return send(tb, t.Session, request)
}

func (t *Tenant) Call(tb testing.TB, method, path string, body any) (int, []byte) {
	tb.Helper()
	return t.CallWithKey(tb, t.Key, method, path, body)
}

func (t *Tenant) CreateWatch(tb testing.TB, query string, sources ...string) string {
	tb.Helper()
	status, body := t.Call(tb, http.MethodPost, "/v1/watches", map[string]any{"name": "watch " + query, "query": query, "sources": sources})
	if status != http.StatusCreated {
		tb.Fatalf("create watch: %d %s", status, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	decodeInto(tb, body, &created)
	return created.ID
}

type CreatedRule struct {
	ID     string `json:"id"`
	Secret string `json:"secret"`
}

func (t *Tenant) CreateRule(tb testing.TB, watchID, destination string) CreatedRule {
	tb.Helper()
	status, body := t.Call(tb, http.MethodPost, "/v1/alert-rules", map[string]any{"watch_id": watchID, "kind": "match", "destination": destination, "filters": map[string]any{}})
	if status != http.StatusCreated {
		tb.Fatalf("create rule: %d %s", status, body)
	}
	var created CreatedRule
	decodeInto(tb, body, &created)
	return created
}

type SignalView struct {
	ID        string   `json:"id"`
	Source    string   `json:"source"`
	URL       string   `json:"url"`
	Text      string   `json:"text"`
	Sentiment string   `json:"sentiment"`
	Topics    []string `json:"topics"`
	Status    string   `json:"status"`
	Sources   []string `json:"sources"`
	URLs      []string `json:"urls"`
}

func (t *Tenant) SearchSignals(tb testing.TB, filters url.Values) []SignalView {
	tb.Helper()
	status, body := t.Call(tb, http.MethodGet, "/v1/signals?"+filters.Encode(), nil)
	if status != http.StatusOK {
		tb.Fatalf("search signals: %d %s", status, body)
	}
	var page struct {
		Items []SignalView `json:"items"`
	}
	decodeInto(tb, body, &page)
	return page.Items
}

func (t *Tenant) AwaitSignals(tb testing.TB, filters url.Values, count int, bound time.Duration) []SignalView {
	tb.Helper()
	var found []SignalView
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	for found = t.SearchSignals(tb, filters); len(found) < count; found = t.SearchSignals(tb, filters) {
		if pause(ctx, 200*time.Millisecond) != nil {
			tb.Fatalf("%d of %d signals for %s indexed within %s: %+v", len(found), count, filters.Encode(), bound, found)
		}
	}
	return found
}

func newJSONRequest(tb testing.TB, method, path string, body any) *http.Request {
	tb.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			tb.Fatalf("encode body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, publicURL+path, reader)
	if err != nil {
		tb.Fatalf("request: %v", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	return request
}

func send(tb testing.TB, client *http.Client, request *http.Request) (int, []byte) {
	tb.Helper()
	response, err := client.Do(request)
	if err != nil {
		tb.Fatalf("%s %s: %v", request.Method, request.URL.Path, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		tb.Fatalf("read %s: %v", request.URL.Path, err)
	}
	return response.StatusCode, body
}

func decodeInto(tb testing.TB, body []byte, target any) {
	tb.Helper()
	if err := json.Unmarshal(body, target); err != nil {
		tb.Fatalf("decode %s: %v", body, err)
	}
}
