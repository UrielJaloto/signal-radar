package httpclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

var errRead = errors.New("read failed")

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) {
	return 0, errRead
}

func (failingBody) Close() error {
	return nil
}

type countingTransport struct {
	next  http.RoundTripper
	calls int
}

func (c *countingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	c.calls++
	return c.next.RoundTrip(request)
}

func trustServer(server *httptest.Server) *tls.Config {
	return server.Client().Transport.(*http.Transport).TLSClientConfig
}

func TestNewClient_Timeouts(t *testing.T) {
	transport := NewClient(ClientSettings{TotalTimeout: time.Minute}).Transport.(*http.Transport)
	if transport.TLSHandshakeTimeout != 5*time.Second || transport.ResponseHeaderTimeout != 10*time.Second || transport.IdleConnTimeout != 90*time.Second {
		t.Fatalf("transport = %+v", transport)
	}
	if transport.Proxy != nil || transport.TLSClientConfig.MinVersion != tls.VersionTLS12 || transport.DialContext == nil {
		t.Fatalf("transport = %+v", transport)
	}
}

func TestNewClient_KeepsStrongerTLS(t *testing.T) {
	transport := NewClient(ClientSettings{TLS: &tls.Config{MinVersion: tls.VersionTLS13}}).Transport.(*http.Transport)
	if transport.TLSClientConfig.MinVersion != tls.VersionTLS13 {
		t.Fatalf("minimum = %x", transport.TLSClientConfig.MinVersion)
	}
}

func TestNewClient_UsesDialContext(t *testing.T) {
	isDialed := false
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		isDialed = true
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	response, err := NewClient(ClientSettings{DialContext: dial}).Get(server.URL)
	if err != nil || !isDialed {
		t.Fatalf("dialed = %t, error = %v", isDialed, err)
	}
	response.Body.Close()
}

func TestNewClient_Redirects(t *testing.T) {
	plain := httptest.NewServer(http.NotFoundHandler())
	defer plain.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.URL.Path == "/final":
			writer.WriteHeader(http.StatusOK)
		case request.URL.Path == "/to-http":
			http.Redirect(writer, request, plain.URL, http.StatusFound)
		case strings.HasPrefix(request.URL.Path, "/loop/"):
			hop, _ := strconv.Atoi(strings.TrimPrefix(request.URL.Path, "/loop/"))
			http.Redirect(writer, request, "/loop/"+strconv.Itoa(hop+1), http.StatusFound)
		default:
			http.Redirect(writer, request, "/final", http.StatusFound)
		}
	}))
	defer server.Close()
	unfollowed, err := NewClient(ClientSettings{TLS: trustServer(server)}).Get(server.URL + "/start")
	if err != nil || unfollowed.StatusCode != http.StatusFound {
		t.Fatalf("unfollowed status = %v, error = %v", unfollowed, err)
	}
	unfollowed.Body.Close()
	follower := NewClient(ClientSettings{TLS: trustServer(server), FollowsRedirects: true})
	followed, err := follower.Get(server.URL + "/start")
	if err != nil || followed.StatusCode != http.StatusOK {
		t.Fatalf("followed = %v, error = %v", followed, err)
	}
	followed.Body.Close()
	for _, path := range []string{"/to-http", "/loop/0"} {
		if _, err := follower.Get(server.URL + path); !errors.Is(err, ErrRedirectRefused) {
			t.Fatalf("%s: error = %v, want %v", path, err, ErrRedirectRefused)
		}
	}
}

func TestNewClient_HeaderTimeout(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	client := NewClient(ClientSettings{})
	client.Transport.(*http.Transport).ResponseHeaderTimeout = 50 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if _, err := client.Do(request); err == nil || !strings.Contains(err.Error(), "awaiting response headers") {
		t.Fatalf("error = %v, want the response header timeout", err)
	}
}

func TestReadBody_Cases(t *testing.T) {
	body, err := ReadBody(&http.Response{Body: io.NopCloser(bytes.NewReader(make([]byte, 10)))}, 10)
	if err != nil || len(body) != 10 {
		t.Fatalf("body = %d bytes, error = %v", len(body), err)
	}
	if _, err := ReadBody(&http.Response{Body: io.NopCloser(bytes.NewReader(make([]byte, 11)))}, 10); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("error = %v, want %v", err, ErrBodyTooLarge)
	}
	if _, err := ReadBody(&http.Response{Body: failingBody{}}, 10); !errors.Is(err, errRead) {
		t.Fatalf("error = %v, want %v", err, errRead)
	}
}

func TestNewClient_WrapsTransport(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	counter := &countingTransport{}
	wrap := func(next http.RoundTripper) http.RoundTripper { counter.next = next; return counter }
	response, err := NewClient(ClientSettings{WrapTransport: wrap}).Get(server.URL)
	if err != nil || counter.calls != 1 {
		t.Fatalf("calls = %d, error = %v", counter.calls, err)
	}
	response.Body.Close()
}
