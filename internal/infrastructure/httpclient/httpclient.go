package httpclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	dialTimeout           = 5 * time.Second
	handshakeTimeout      = 5 * time.Second
	responseHeaderTimeout = 10 * time.Second
	idleConnectionTimeout = 90 * time.Second
	maximumRedirects      = 5
	secureScheme          = "https"
)

var (
	ErrRedirectRefused = errors.New("redirect refused")
	ErrBodyTooLarge    = errors.New("response body too large")
)

type ClientSettings struct {
	TotalTimeout     time.Duration
	TLS              *tls.Config
	DialContext      func(ctx context.Context, network, address string) (net.Conn, error)
	WrapTransport    func(http.RoundTripper) http.RoundTripper
	FollowsRedirects bool
}

func NewClient(settings ClientSettings) *http.Client {
	var transport http.RoundTripper = buildTransport(settings)
	if settings.WrapTransport != nil {
		transport = settings.WrapTransport(transport)
	}
	checkRedirect := refuseRedirect
	if settings.FollowsRedirects {
		checkRedirect = checkSecureRedirect
	}
	return &http.Client{Timeout: settings.TotalTimeout, Transport: transport, CheckRedirect: checkRedirect}
}

func buildTransport(settings ClientSettings) *http.Transport {
	dial := settings.DialContext
	if dial == nil {
		dial = (&net.Dialer{Timeout: dialTimeout}).DialContext
	}
	clientConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if settings.TLS != nil {
		clientConfig = settings.TLS.Clone()
		clientConfig.MinVersion = max(clientConfig.MinVersion, tls.VersionTLS12)
	}
	return &http.Transport{
		Proxy: nil, DialContext: dial, TLSClientConfig: clientConfig, ForceAttemptHTTP2: true,
		TLSHandshakeTimeout: handshakeTimeout, ResponseHeaderTimeout: responseHeaderTimeout, IdleConnTimeout: idleConnectionTimeout,
	}
}

func refuseRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func checkSecureRedirect(request *http.Request, previous []*http.Request) error {
	if request.URL.Scheme != secureScheme || len(previous) > maximumRedirects {
		return fmt.Errorf("%w: to %s after %d hops", ErrRedirectRefused, request.URL.Scheme, len(previous))
	}
	return nil
}

func ReadBody(response *http.Response, limit int64) ([]byte, error) {
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	if int64(len(body)) > limit {
		return nil, ErrBodyTooLarge
	}
	return body, nil
}
