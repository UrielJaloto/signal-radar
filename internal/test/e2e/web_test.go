//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const (
	liveURL         = "ws://localhost:8080/v1/live"
	liveBound       = 20 * time.Second
	floodEvents     = 5000
	floodBatch      = 100
	floodPause      = 100 * time.Millisecond
	floodBound      = 5 * time.Minute
	slowReceiveSize = 4 << 10
)

func dialLive(t *testing.T, tenant *Tenant, dialer *net.Dialer) *websocket.Conn {
	t.Helper()
	transport := &http.Transport{DialContext: dialer.DialContext}
	header := http.Header{"Authorization": {"ApiKey " + tenant.Key}}
	socket, response, err := websocket.Dial(testContext(t), liveURL, &websocket.DialOptions{HTTPClient: &http.Client{Transport: transport}, HTTPHeader: header})
	if err != nil {
		t.Fatalf("live dial: %v %v", err, response)
	}
	socket.SetReadLimit(1 << 20)
	t.Cleanup(func() { _ = socket.CloseNow() })
	return socket
}

func smallReceiveBuffer() *net.Dialer {
	return &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var setErr error
		err := raw.Control(func(descriptor uintptr) {
			setErr = syscall.SetsockoptInt(int(descriptor), syscall.SOL_SOCKET, syscall.SO_RCVBUF, slowReceiveSize)
		})
		return errors.Join(err, setErr)
	}}
}

func readLiveText(ctx context.Context, socket *websocket.Conn) (string, error) {
	_, payload, err := socket.Read(ctx)
	if err != nil {
		return "", err
	}
	var event struct {
		Text string `json:"text"`
	}
	err = json.Unmarshal(payload, &event)
	return event.Text, err
}

func TestE2E_LiveFeed(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, "live")
	tenant.CreateWatch(t, term)
	fast := dialLive(t, tenant, &net.Dialer{})
	pause(testContext(t), matchPropagation)
	t.Run("new signal arrives on the socket", func(t *testing.T) {
		stack.Jetstream.PushPost("liveauthor", "first "+term)
		ctx, cancel := context.WithTimeout(context.Background(), liveBound)
		defer cancel()
		text, err := readLiveText(ctx, fast)
		if err != nil || !strings.Contains(text, term) {
			t.Fatalf("live event = %q, %v", text, err)
		}
	})
	t.Run("slow client is closed while the fast one keeps up", func(t *testing.T) {
		slow := dialLive(t, tenant, smallReceiveBuffer())
		ctx, cancel := context.WithTimeout(context.Background(), floodBound)
		defer cancel()
		delivered := make(chan error, 1)
		go func() { delivered <- readFlood(ctx, fast) }()
		padding := strings.Repeat("x", 1000)
		for index := range floodEvents {
			if index > 0 && index%floodBatch == 0 {
				pause(testContext(t), floodPause)
			}
			stack.Jetstream.PushPost("floodauthor", fmt.Sprintf("flood %s %d %s", term, index, padding))
		}
		if err := <-delivered; err != nil {
			t.Fatal(err)
		}
		assertClosedAsSlow(t, ctx, slow)
	})
}

func readFlood(ctx context.Context, fast *websocket.Conn) error {
	seen := map[string]bool{}
	for len(seen) < floodEvents {
		text, err := readLiveText(ctx, fast)
		if err != nil {
			return fmt.Errorf("fast client lost the stream after %d events: %w", len(seen), err)
		}
		seen[text] = true
	}
	return nil
}

func assertClosedAsSlow(t *testing.T, ctx context.Context, slow *websocket.Conn) {
	t.Helper()
	for {
		if _, _, err := slow.Read(ctx); err != nil {
			if !isClosedAsSlow(err) {
				t.Fatalf("slow client ended with %v (status %d), want 1008 or a dropped connection", err, websocket.CloseStatus(err))
			}
			return
		}
	}
}

func TestE2E_LoginFlow(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	t.Run("authorization request uses PKCE", func(t *testing.T) {
		client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		response, err := client.Get(publicURL + "/auth/login")
		if err != nil {
			t.Fatalf("login: %v", err)
		}
		_ = response.Body.Close()
		location, _ := url.Parse(response.Header.Get("Location"))
		query := location.Query()
		if query.Get("code_challenge_method") != "S256" || query.Get("code_challenge") == "" || query.Get("state") == "" || query.Get("nonce") == "" {
			t.Fatalf("authorization request %s lacks PKCE, state or nonce", location)
		}
	})
	tenant := stack.SignIn(t)
	t.Run("session cookie flags", func(t *testing.T) {
		cookie := tenant.Jar.Issued(sessionCookie)
		if cookie == nil || !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteLaxMode || cookie.Path != "/" {
			t.Fatalf("session cookie = %+v, want Secure, HttpOnly, SameSite=Lax, Path=/", cookie)
		}
	})
	t.Run("form post needs the csrf token", func(t *testing.T) {
		watch := map[string]any{"name": "csrf", "query": uniqueTerm(stack, "csrf")}
		if status, body := tenant.SessionCall(t, http.MethodPost, "/v1/watches", watch, ""); status != http.StatusForbidden {
			t.Fatalf("without csrf: %d %s, want 403", status, body)
		}
		if status, body := tenant.SessionCall(t, http.MethodPost, "/v1/watches", watch, tenant.CSRF); status != http.StatusCreated {
			t.Fatalf("with csrf: %d %s, want 201", status, body)
		}
	})
	t.Run("logout clears the cookie", func(t *testing.T) {
		assertLogoutClearsSession(t, tenant)
	})
}

func assertLogoutClearsSession(t *testing.T, tenant *Tenant) {
	t.Helper()
	client := *tenant.Session
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	form := url.Values{"csrf_token": {tenant.CSRF}}
	response, err := client.PostForm(publicURL+"/auth/logout", form)
	if err != nil {
		t.Fatalf("logout: %v", err)
	}
	_ = response.Body.Close()
	if cookie := tenant.Jar.Issued(sessionCookie); cookie == nil || cookie.MaxAge >= 0 || cookie.Value != "" {
		t.Fatalf("logout left the session cookie %+v", cookie)
	}
	if status, _ := tenant.SessionCall(t, http.MethodGet, "/v1/watches", nil, ""); status != http.StatusUnauthorized {
		t.Fatalf("after logout: %d, want 401", status)
	}
}

func isClosedAsSlow(err error) bool {
	if websocket.CloseStatus(err) == websocket.StatusPolicyViolation {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}
