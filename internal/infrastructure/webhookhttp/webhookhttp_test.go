package webhookhttp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
)

const testSecret = "whsec_example"

type timedWaiter struct {
	deadline time.Time
	channel  chan time.Time
}

type fakeClock struct {
	mutex   sync.Mutex
	now     time.Time
	waiters []timedWaiter
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 3, 14, 9, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) After(duration time.Duration) <-chan time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	channel := make(chan time.Time, 1)
	c.waiters = append(c.waiters, timedWaiter{deadline: c.now.Add(duration), channel: channel})
	return channel
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(duration)
	pending := c.waiters[:0]
	for _, waiter := range c.waiters {
		if waiter.deadline.After(c.now) {
			pending = append(pending, waiter)
			continue
		}
		waiter.channel <- c.now
	}
	c.waiters = pending
}

func (c *fakeClock) countWaiters() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.waiters)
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

func writeAuthority(t *testing.T, server *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.pem")
	encoded := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatalf("writing ca: %v", err)
	}
	return path
}

func resolveTo(addresses ...string) func(context.Context, string, string) ([]netip.Addr, error) {
	return func(context.Context, string, string) ([]netip.Addr, error) {
		parsed := make([]netip.Addr, 0, len(addresses))
		for _, address := range addresses {
			parsed = append(parsed, netip.MustParseAddr(address))
		}
		return parsed, nil
	}
}

func newSenderForTest(t *testing.T, server *httptest.Server, timeout time.Duration) (*Sender, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	settings := SenderSettings{Timeout: timeout, AllowedPrefixes: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, CAFile: writeAuthority(t, server)}
	sender, err := NewSender(settings, clock)
	if err != nil {
		t.Fatalf("NewSender error = %v", err)
	}
	sender.dialer.lookupHost = resolveTo("127.0.0.1")
	return sender, clock
}

func hookURL(server *httptest.Server) string {
	return "https://example.com:" + server.URL[strings.LastIndex(server.URL, ":")+1:] + "/hook"
}

func webhookRequest(server *httptest.Server) alerting.WebhookRequest {
	return alerting.WebhookRequest{DeliveryID: "d-1", Destination: hookURL(server), Secret: testSecret, Payload: []byte(`{"ok":true}`)}
}

func startTLS(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		handler(writer, request)
	}))
	t.Cleanup(server.Close)
	return server, &calls
}

func TestGuard_CheckAddress_AllowedPrefix(t *testing.T) {
	guard := NewGuard([]netip.Prefix{netip.MustParsePrefix("10.1.0.0/16")})
	if err := guard.CheckAddress(netip.MustParseAddr("10.1.2.3")); err != nil {
		t.Fatalf("allowed error = %v", err)
	}
	if err := guard.CheckAddress(netip.MustParseAddr("10.2.0.1")); !errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("blocked error = %v", err)
	}
}

func TestGuard_CheckAddress_UsesDomainTable(t *testing.T) {
	guard := NewGuard(nil)
	for _, address := range []string{"::ffff:127.0.0.1", "64:ff9b::a9fe:a9fe", "10.0.0.1", "169.254.169.254", "::1"} {
		if err := guard.CheckAddress(netip.MustParseAddr(address)); !errors.Is(err, ErrBlockedDestination) {
			t.Fatalf("%s error = %v", address, err)
		}
	}
	if err := guard.CheckAddress(netip.MustParseAddr("8.8.8.8")); err != nil {
		t.Fatalf("public error = %v", err)
	}
}

func TestGuardedDialer_Errors(t *testing.T) {
	failure := errors.New("no such host")
	dialer := &guardedDialer{guard: NewGuard(nil), lookupHost: func(context.Context, string, string) ([]netip.Addr, error) { return nil, failure }, dialer: &net.Dialer{}}
	if _, err := dialer.DialContext(t.Context(), "tcp", "no-port"); err == nil {
		t.Fatal("address without port dialed")
	}
	if _, err := dialer.DialContext(t.Context(), "tcp", "hooks.example.com:443"); !errors.Is(err, failure) {
		t.Fatalf("lookup error = %v", err)
	}
	dialer.lookupHost = resolveTo()
	if _, err := dialer.DialContext(t.Context(), "tcp", "hooks.example.com:443"); !errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("empty lookup error = %v", err)
	}
}

func TestGuardedDialer_TriesTheNextAddressWhenOneRefuses(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	refusing, err := net.Listen("tcp", "127.0.0.2:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	_ = refusing.Close()
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	allowed := []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	dialer := &guardedDialer{guard: NewGuard(allowed), lookupHost: resolveTo("10.0.0.1", "127.0.0.2", "127.0.0.1"), dialer: &net.Dialer{}}
	connection, err := dialer.DialContext(t.Context(), "tcp", "hooks.example.com:"+port)
	if err != nil {
		t.Fatalf("dial = %v, want the third address", err)
	}
	_ = connection.Close()
	dialer.lookupHost = resolveTo("10.0.0.1", "127.0.0.2")
	_, err = dialer.DialContext(t.Context(), "tcp", "hooks.example.com:"+port)
	if !errors.Is(err, ErrBlockedDestination) || !strings.Contains(err.Error(), "127.0.0.2") {
		t.Fatalf("all failing error = %v, want the refusal and the dial failure", err)
	}
}

func TestNewSender_AuthorityErrors(t *testing.T) {
	clock := newFakeClock()
	if _, err := NewSender(SenderSettings{CAFile: filepath.Join(t.TempDir(), "missing.pem")}, clock); err == nil {
		t.Fatal("missing ca accepted")
	}
	empty := filepath.Join(t.TempDir(), "empty.pem")
	_ = os.WriteFile(empty, []byte("nothing"), 0o600)
	if _, err := NewSender(SenderSettings{CAFile: empty}, clock); !errors.Is(err, ErrInvalidCertificateAuthority) {
		t.Fatalf("empty ca error = %v", err)
	}
	if sender, err := NewSender(SenderSettings{}, clock); err != nil || sender == nil {
		t.Fatalf("system roots error = %v", err)
	}
}

func TestSender_IgnoresProxyEnvironment(t *testing.T) {
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer proxy.Close()
	var proxied atomic.Int32
	go func() {
		for connection, err := proxy.Accept(); err == nil; connection, err = proxy.Accept() {
			proxied.Add(1)
			connection.Close()
		}
	}()
	t.Setenv("HTTPS_PROXY", "http://"+proxy.Addr().String())
	t.Setenv("HTTP_PROXY", "http://"+proxy.Addr().String())
	server, _ := startTLS(t, func(http.ResponseWriter, *http.Request) {})
	sender, _ := newSenderForTest(t, server, time.Second)
	if err := sender.SendWebhook(t.Context(), webhookRequest(server)); err != nil || proxied.Load() != 0 {
		t.Fatalf("error = %v, proxied = %d", err, proxied.Load())
	}
}

func TestSender_SendWebhook_RebindingBlocked(t *testing.T) {
	server, calls := startTLS(t, func(http.ResponseWriter, *http.Request) {})
	sender, err := NewSender(SenderSettings{Timeout: time.Second, CAFile: writeAuthority(t, server)}, newFakeClock())
	if err != nil {
		t.Fatalf("NewSender error = %v", err)
	}
	sender.dialer.lookupHost = resolveTo("127.0.0.1")
	request := webhookRequest(server)
	request.Destination = strings.Replace(request.Destination, "example.com", "hooks.example.com", 1)
	if err := sender.SendWebhook(t.Context(), request); !errors.Is(err, ErrBlockedDestination) || calls.Load() != 0 {
		t.Fatalf("error = %v, calls = %d", err, calls.Load())
	}
}

func TestSender_SendWebhook_SignatureVerifies(t *testing.T) {
	received := make(chan *http.Request, 1)
	bodies := make(chan []byte, 1)
	server, _ := startTLS(t, func(_ http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		received <- request
		bodies <- body
	})
	sender, clock := newSenderForTest(t, server, time.Second)
	if err := sender.SendWebhook(t.Context(), webhookRequest(server)); err != nil {
		t.Fatalf("error = %v", err)
	}
	request, body := <-received, <-bodies
	timestamp := clock.Now().Unix()
	authenticator := hmac.New(sha256.New, []byte(testSecret))
	authenticator.Write([]byte(strings.Join([]string{strconv.FormatInt(timestamp, 10), string(body)}, ".")))
	want := "t=" + strconv.FormatInt(timestamp, 10) + ",v1=" + hex.EncodeToString(authenticator.Sum(nil))
	if request.Header.Get("Radar-Signature") != want || request.Header.Get("Radar-Delivery-ID") != "d-1" {
		t.Fatalf("headers = %v, want signature %q", request.Header, want)
	}
	if request.Header.Get("Content-Type") != "application/json" || request.Header.Get("User-Agent") != "signal-radar-webhook/1" {
		t.Fatalf("headers = %v", request.Header)
	}
}

func TestSender_SendWebhook_NoRedirect(t *testing.T) {
	server, _ := startTLS(t, func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, "https://example.com/elsewhere", http.StatusFound)
	})
	sender, _ := newSenderForTest(t, server, time.Second)
	var failed *DeliveryError
	if err := sender.SendWebhook(t.Context(), webhookRequest(server)); !errors.As(err, &failed) || failed.Status != http.StatusFound || err.Error() != "webhook answered 302" {
		t.Fatalf("error = %v", err)
	}
}

func TestSender_SendWebhook_Non2xx_ClosesWithoutDrainingTheBody(t *testing.T) {
	abandoned := make(chan struct{})
	server, _ := startTLS(t, func(writer http.ResponseWriter, _ *http.Request) {
		defer close(abandoned)
		writer.WriteHeader(http.StatusInternalServerError)
		chunk := make([]byte, 1<<10)
		for {
			if _, err := writer.Write(chunk); err != nil {
				return
			}
		}
	})
	sender, _ := newSenderForTest(t, server, 5*time.Second)
	var failed *DeliveryError
	if err := sender.SendWebhook(t.Context(), webhookRequest(server)); !errors.As(err, &failed) || failed.Status != http.StatusInternalServerError {
		t.Fatalf("error = %v", err)
	}
	select {
	case <-abandoned:
	case <-time.After(5 * time.Second):
		t.Fatal("the sender kept the connection open on an endless body")
	}
}

func TestSender_SendWebhook_Timeout(t *testing.T) {
	stop := make(chan struct{})
	server, _ := startTLS(t, func(_ http.ResponseWriter, request *http.Request) {
		select {
		case <-request.Context().Done():
		case <-stop:
		}
	})
	t.Cleanup(func() { close(stop) })
	sender, _ := newSenderForTest(t, server, 100*time.Millisecond)
	var timeout interface{ Timeout() bool }
	if err := sender.SendWebhook(t.Context(), webhookRequest(server)); !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("error = %v", err)
	}
}

func TestSender_SendWebhook_InvalidDestination(t *testing.T) {
	server, _ := startTLS(t, func(http.ResponseWriter, *http.Request) {})
	sender, _ := newSenderForTest(t, server, time.Second)
	if err := sender.SendWebhook(t.Context(), alerting.WebhookRequest{Destination: "://bad"}); err == nil {
		t.Fatal("invalid destination sent")
	}
}

func holdingServer(t *testing.T) (*httptest.Server, *atomic.Int32, *atomic.Int32, chan struct{}) {
	t.Helper()
	var inFlight, peak atomic.Int32
	release := make(chan struct{})
	server, _ := startTLS(t, func(http.ResponseWriter, *http.Request) {
		current := inFlight.Add(1)
		for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
		}
		<-release
		inFlight.Add(-1)
	})
	return server, &inFlight, &peak, release
}

func sendInBackground(sender *Sender, ctx context.Context, request alerting.WebhookRequest) chan error {
	done := make(chan error, 1)
	go func() { done <- sender.SendWebhook(ctx, request) }()
	return done
}

func TestHostLimiter_InFlight(t *testing.T) {
	server, inFlight, peak, release := holdingServer(t)
	sender, _ := newSenderForTest(t, server, 5*time.Second)
	results := make([]chan error, 6)
	for index := range results {
		results[index] = sendInBackground(sender, t.Context(), webhookRequest(server))
	}
	waitFor(t, func() bool { return inFlight.Load() == 5 })
	close(release)
	for _, result := range results {
		if err := <-result; err != nil {
			t.Fatalf("error = %v", err)
		}
	}
	if peak.Load() != 5 {
		t.Fatalf("peak in flight = %d", peak.Load())
	}
}

func TestSender_SendWebhook_HostBusy(t *testing.T) {
	server, inFlight, _, release := holdingServer(t)
	sender, _ := newSenderForTest(t, server, 5*time.Second)
	held := make([]chan error, 5)
	for index := range held {
		held[index] = sendInBackground(sender, t.Context(), webhookRequest(server))
	}
	waitFor(t, func() bool { return inFlight.Load() == 5 })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := sender.SendWebhook(ctx, webhookRequest(server)); !errors.Is(err, alerting.ErrHostBusy) || inFlight.Load() != 5 {
		t.Fatalf("error = %v", err)
	}
	close(release)
	for _, result := range held {
		<-result
	}
}

func TestHostLimiter_RatePerMinute(t *testing.T) {
	clock := newFakeClock()
	limiter := newHostLimiter(clock)
	for index := range 60 {
		release, err := limiter.acquireSendSlot(t.Context(), "hooks.example.com")
		if err != nil {
			t.Fatalf("send %d error = %v", index, err)
		}
		release()
	}
	done := make(chan error, 1)
	go func() {
		release, err := limiter.acquireSendSlot(t.Context(), "hooks.example.com")
		if err == nil {
			release()
		}
		done <- err
	}()
	waitFor(t, func() bool { return clock.countWaiters() == 1 })
	clock.Advance(59 * time.Second)
	select {
	case <-done:
		t.Fatal("61st send passed inside the window")
	default:
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestHostLimiter_RateWaitCanceled(t *testing.T) {
	clock := newFakeClock()
	limiter := newHostLimiter(clock)
	for range 60 {
		release, _ := limiter.acquireSendSlot(t.Context(), "hooks.example.com")
		release()
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := limiter.acquireSendSlot(ctx, "hooks.example.com")
		done <- err
	}()
	waitFor(t, func() bool { return clock.countWaiters() == 1 })
	cancel()
	if err := <-done; !errors.Is(err, alerting.ErrHostBusy) {
		t.Fatalf("error = %v", err)
	}
	if release, err := limiter.acquireSendSlot(context.Background(), "other.example.com"); err != nil {
		t.Fatalf("other host error = %v", err)
	} else {
		release()
	}
}
