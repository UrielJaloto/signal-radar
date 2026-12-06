package web

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
)

const (
	pingInterval        = 30 * time.Second
	reauthorizeInterval = time.Minute
	liveBuffer          = 256
)

type fakeSubscription struct {
	events chan []byte
	done   chan struct{}
	once   sync.Once
	mutex  sync.Mutex
	err    error
}

func (s *fakeSubscription) Events() <-chan []byte { return s.events }
func (s *fakeSubscription) Done() <-chan struct{} { return s.done }
func (s *fakeSubscription) WatchIDs() []string    { return nil }

func (s *fakeSubscription) Err() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.err
}

func (s *fakeSubscription) TrySend(payload []byte) bool {
	select {
	case s.events <- payload:
		return true
	default:
		s.finish(live.ErrSlowConsumer)
		return false
	}
}

func (s *fakeSubscription) finish(cause error) {
	s.once.Do(func() {
		s.mutex.Lock()
		s.err = cause
		s.mutex.Unlock()
		close(s.done)
	})
}

type fakeHub struct {
	mutex         sync.Mutex
	limit         int
	failure       error
	subscriptions []*fakeSubscription
	watchIDs      []string
}

func (h *fakeHub) Subscribe(_ context.Context, _ actor.Actor, input live.SubscribeInput) (live.Subscription, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if h.failure != nil {
		return nil, h.failure
	}
	if len(h.subscriptions) >= h.limit {
		return nil, live.ErrTooManySubscriptions
	}
	added := &fakeSubscription{events: make(chan []byte, liveBuffer), done: make(chan struct{})}
	h.subscriptions, h.watchIDs = append(h.subscriptions, added), input.WatchIDs
	return added, nil
}

func (h *fakeHub) Unsubscribe(subscription live.Subscription) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	for index, held := range h.subscriptions {
		if held == subscription {
			h.subscriptions = append(h.subscriptions[:index], h.subscriptions[index+1:]...)
			held.finish(nil)
			return
		}
	}
}

func (h *fakeHub) count() int {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return len(h.subscriptions)
}

func (h *fakeHub) at(index int) *fakeSubscription {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.subscriptions[index]
}

func (h *fakeHub) broadcast(payload string) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	for _, subscription := range h.subscriptions {
		subscription.TrySend([]byte(payload))
	}
}

type fakeLiveAuth struct {
	mutex     sync.Mutex
	principal authentication.Principal
	failure   error
}

func (a *fakeLiveAuth) read() (authentication.Principal, error) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	return a.principal, a.failure
}

func (a *fakeLiveAuth) update(change func(*fakeLiveAuth)) {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	change(a)
}

func (a *fakeLiveAuth) AuthenticateBearer(context.Context, string) (authentication.Principal, error) {
	return a.read()
}

func (a *fakeLiveAuth) AuthenticateKey(context.Context, string) (authentication.Principal, error) {
	return a.read()
}

func (a *fakeLiveAuth) AuthenticateSession(context.Context, string) (authentication.SessionPrincipal, error) {
	principal, err := a.read()
	return authentication.SessionPrincipal{Principal: principal, CSRFToken: validCSRF}, err
}

type fakeTickers struct {
	pings  chan time.Time
	checks chan time.Time
}

func (f *fakeTickers) NewTicker(duration time.Duration) (<-chan time.Time, func()) {
	if duration == pingInterval {
		return f.pings, func() {}
	}
	return f.checks, func() {}
}

type liveRig struct {
	server     *httptest.Server
	hub        *fakeHub
	authorizer *fakeLiveAuth
	tickers    *fakeTickers
}

func newLiveRig(t *testing.T, writeTimeout time.Duration) *liveRig {
	t.Helper()
	rig := &liveRig{
		hub:        &fakeHub{limit: 10},
		authorizer: &fakeLiveAuth{principal: authentication.Principal{TenantID: "t-1", UserID: "u-1", Role: "viewer"}},
		tickers:    &fakeTickers{pings: make(chan time.Time), checks: make(chan time.Time)},
	}
	handler := NewLiveHandler(LiveDependencies{
		Authenticator: rig.authorizer, Subscriber: rig.hub, Tickers: rig.tickers, IDs: fixedIDs{},
		Settings: LiveSettings{PublicHost: "radar.example.com", ReauthorizeInterval: reauthorizeInterval, PingInterval: pingInterval, WriteTimeout: 10 * time.Second},
	})
	rig.server = httptest.NewUnstartedServer(handler)
	rig.server.Config.WriteTimeout = writeTimeout
	rig.server.Start()
	t.Cleanup(rig.server.Close)
	return rig
}

func (r *liveRig) dial(t *testing.T, header http.Header, client *http.Client) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address := "ws" + strings.TrimPrefix(r.server.URL, "http") + "/v1/live?watch_id=w-1"
	socket, response, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: header, HTTPClient: client})
	if socket != nil {
		t.Cleanup(func() { socket.CloseNow() })
	}
	return socket, response, err
}

func (r *liveRig) connect(t *testing.T, header http.Header) *websocket.Conn {
	t.Helper()
	before := r.hub.count()
	socket, _, err := r.dial(t, header, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	waitFor(t, func() bool { return r.hub.count() == before+1 })
	return socket
}

func sessionHeader() http.Header {
	return http.Header{"Cookie": {sessionCookieName + "=" + validSession}}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for !condition() {
		if deadline.Err() != nil {
			t.Fatal("condition not reached")
		}
		runtime.Gosched()
	}
}

func readMessage(t *testing.T, socket *websocket.Conn) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, payload, err := socket.Read(ctx)
	return string(payload), err
}

func expectClose(t *testing.T, socket *websocket.Conn, code websocket.StatusCode, reason string) {
	t.Helper()
	for {
		_, err := readMessage(t, socket)
		if err == nil {
			continue
		}
		var closed websocket.CloseError
		if !errors.As(err, &closed) || closed.Code != code || closed.Reason != reason {
			t.Fatalf("close = %v, want %d %q", err, code, reason)
		}
		return
	}
}

func TestLiveHandler_ServeHTTP_ReceivesTenantEvents(t *testing.T) {
	rig := newLiveRig(t, 0)
	socket := rig.connect(t, sessionHeader())
	rig.hub.broadcast(`{"id":"s-1"}`)
	if payload, err := readMessage(t, socket); err != nil || payload != `{"id":"s-1"}` {
		t.Fatalf("payload %q, err %v", payload, err)
	}
	if len(rig.hub.watchIDs) != 1 || rig.hub.watchIDs[0] != "w-1" {
		t.Fatalf("watch ids = %v", rig.hub.watchIDs)
	}
	_ = socket.Close(websocket.StatusNormalClosure, "bye")
	waitFor(t, func() bool { return rig.hub.count() == 0 })
}

func TestLiveHandler_ServeHTTP_RejectsForeignOrigin(t *testing.T) {
	rig := newLiveRig(t, 0)
	header := sessionHeader()
	header.Set("Origin", "https://evil.example")
	if _, response, err := rig.dial(t, header, nil); err == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("foreign origin: %v %v", err, response)
	}
	waitFor(t, func() bool { return rig.hub.count() == 0 })
	rig.hub.limit = 0
	if _, response, err := rig.dial(t, header, nil); err == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("foreign origin over limit: %v %v", err, response)
	}
}

func TestLiveHandler_ServeHTTP_TooManyConnections(t *testing.T) {
	rig := newLiveRig(t, 0)
	rig.hub.limit = 1
	rig.connect(t, sessionHeader())
	second, _, err := rig.dial(t, sessionHeader(), nil)
	if err != nil {
		t.Fatalf("second dial: %v", err)
	}
	expectClose(t, second, websocket.StatusTryAgainLater, "too many live connections")
}

func TestLiveHandler_ServeHTTP_SlowClientDisconnected(t *testing.T) {
	rig := newLiveRig(t, 0)
	healthy := rig.connect(t, sessionHeader())
	smallBuffer := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		socket, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err == nil {
			_ = socket.(*net.TCPConn).SetReadBuffer(4096)
		}
		return socket, err
	}}}
	slow, _, err := rig.dial(t, sessionHeader(), smallBuffer)
	if err != nil {
		t.Fatalf("slow dial: %v", err)
	}
	waitFor(t, func() bool { return rig.hub.count() == 2 })
	event := strings.Repeat("x", 1024)
	slowSubscription := rig.hub.at(1)
	for range 5000 {
		slowSubscription.TrySend([]byte(event))
	}
	expectClose(t, slow, websocket.StatusPolicyViolation, "slow consumer")
	rig.hub.broadcast("after")
	if payload, err := readMessage(t, healthy); err != nil || payload != "after" {
		t.Fatalf("healthy client: %q %v", payload, err)
	}
}

func TestLiveHandler_ServeHTTP_Unauthenticated(t *testing.T) {
	rig := newLiveRig(t, 0)
	if _, response, err := rig.dial(t, nil, nil); err == nil || response.StatusCode != http.StatusUnauthorized || response.Header.Get("WWW-Authenticate") == "" {
		t.Fatalf("no credentials: %v %v", err, response)
	}
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.failure = access.ErrInvalidCredentials })
	if _, response, err := rig.dial(t, http.Header{"Authorization": {"ApiKey rk_1"}}, nil); err == nil || response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("rejected key: %v %v", err, response)
	}
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.failure = outageError{} })
	if _, response, err := rig.dial(t, http.Header{"Authorization": {"Bearer token"}}, nil); err == nil || response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("outage: %v %v", err, response)
	}
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.failure, authorizer.principal.Role = nil, "emperor" })
	if _, response, err := rig.dial(t, sessionHeader(), nil); err == nil || response.StatusCode != http.StatusForbidden {
		t.Fatalf("invalid actor: %v %v", err, response)
	}
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.principal.Role = "viewer" })
	rig.hub.failure = live.ErrWatchNotFound
	if _, response, err := rig.dial(t, sessionHeader(), nil); err == nil || response.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown watch: %v %v", err, response)
	}
}

func TestLiveHandler_ServeHTTP_MovedToOtherTenant(t *testing.T) {
	rig := newLiveRig(t, 0)
	socket := rig.connect(t, sessionHeader())
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.principal.TenantID = "t-2" })
	rig.tickers.checks <- time.Time{}
	expectClose(t, socket, websocket.StatusPolicyViolation, "unauthorized")
	waitFor(t, func() bool { return rig.hub.count() == 0 })
}

func TestLiveHandler_ServeHTTP_ReauthorizeDuringOutage(t *testing.T) {
	rig := newLiveRig(t, 0)
	socket := rig.connect(t, http.Header{"Authorization": {"Bearer token"}})
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.failure = outageError{} })
	rig.tickers.checks <- time.Time{}
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.failure = nil })
	rig.tickers.checks <- time.Time{}
	rig.hub.broadcast("still here")
	if payload, err := readMessage(t, socket); err != nil || payload != "still here" {
		t.Fatalf("after outage: %q %v", payload, err)
	}
}

func TestLiveHandler_ServeHTTP_RevokedDuringConnection(t *testing.T) {
	rig := newLiveRig(t, 0)
	rig.authorizer.update(func(authorizer *fakeLiveAuth) {
		authorizer.principal = authentication.Principal{TenantID: "t-1", APIKeyID: "k-1", Scopes: []string{apikey.ScopeReadSignals}}
	})
	socket := rig.connect(t, http.Header{"Authorization": {"ApiKey rk_1"}})
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.failure = access.ErrInvalidCredentials })
	rig.tickers.checks <- time.Time{}
	expectClose(t, socket, websocket.StatusPolicyViolation, "unauthorized")
}

func TestLiveHandler_ServeHTTP_ScopeRemoved(t *testing.T) {
	rig := newLiveRig(t, 0)
	rig.authorizer.update(func(authorizer *fakeLiveAuth) {
		authorizer.principal = authentication.Principal{TenantID: "t-1", APIKeyID: "k-1", Scopes: []string{apikey.ScopeReadSignals}}
	})
	socket := rig.connect(t, http.Header{"Authorization": {"ApiKey rk_1"}})
	rig.authorizer.update(func(authorizer *fakeLiveAuth) { authorizer.principal.Scopes = []string{"watches:read"} })
	rig.tickers.checks <- time.Time{}
	expectClose(t, socket, websocket.StatusPolicyViolation, "unauthorized")
}

func TestLiveHandler_ServeHTTP_SubscriptionEnded(t *testing.T) {
	rig := newLiveRig(t, 0)
	socket := rig.connect(t, sessionHeader())
	rig.hub.at(0).finish(nil)
	expectClose(t, socket, websocket.StatusGoingAway, "subscription ended")
}

func TestLiveHandler_ServeHTTP_OutlivesWriteTimeout(t *testing.T) {
	rig := newLiveRig(t, 100*time.Millisecond)
	socket := rig.connect(t, sessionHeader())
	messages := make(chan string, 1)
	go func() {
		for {
			payload, err := readMessage(t, socket)
			if err != nil {
				close(messages)
				return
			}
			messages <- payload
		}
	}()
	kept, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for kept.Err() == nil {
		rig.tickers.pings <- time.Time{}
	}
	rig.hub.broadcast("late")
	if payload := <-messages; payload != "late" {
		t.Fatalf("after one second: %q", payload)
	}
}
