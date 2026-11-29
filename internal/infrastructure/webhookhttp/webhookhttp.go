package webhookhttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
)

const (
	userAgent            = "signal-radar-webhook/1"
	responseDiscardLimit = 4 << 10
	hostConcurrency      = 5
	hostSendsPerWindow   = 60
	hostWindow           = time.Minute
	dialTimeout          = 5 * time.Second
)

var ErrInvalidCertificateAuthority = errors.New("no certificate found in the webhook ca file")

type senderClock interface {
	Now() time.Time
	After(duration time.Duration) <-chan time.Time
}

type SenderSettings struct {
	Timeout         time.Duration
	AllowedPrefixes []netip.Prefix
	CAFile          string
}

type DeliveryError struct {
	Status int
}

func (e *DeliveryError) Error() string {
	return "webhook answered " + strconv.Itoa(e.Status)
}

type Sender struct {
	client  *http.Client
	dialer  *guardedDialer
	limiter *hostLimiter
	clock   senderClock
}

func NewSender(settings SenderSettings, clock senderClock) (*Sender, error) {
	roots, err := loadRoots(settings.CAFile)
	if err != nil {
		return nil, err
	}
	dialer := &guardedDialer{guard: NewGuard(settings.AllowedPrefixes), lookupHost: net.DefaultResolver.LookupNetIP, dialer: &net.Dialer{Timeout: dialTimeout}}
	client := httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: settings.Timeout, TLS: &tls.Config{RootCAs: roots}, DialContext: dialer.DialContext})
	return &Sender{client: client, dialer: dialer, limiter: newHostLimiter(clock), clock: clock}, nil
}

func loadRoots(caFile string) (*x509.CertPool, error) {
	if caFile == "" {
		return nil, nil
	}
	roots, rootsError := x509.SystemCertPool()
	authority, readError := os.ReadFile(caFile)
	if err := errors.Join(rootsError, readError); err != nil {
		return nil, fmt.Errorf("loading webhook roots: %w", err)
	}
	if !roots.AppendCertsFromPEM(authority) {
		return nil, ErrInvalidCertificateAuthority
	}
	return roots, nil
}

func (s *Sender) SendWebhook(ctx context.Context, request alerting.WebhookRequest) error {
	outgoing, err := http.NewRequestWithContext(ctx, http.MethodPost, request.Destination, bytes.NewReader(request.Payload))
	if err != nil {
		return fmt.Errorf("building webhook request: %w", err)
	}
	release, err := s.limiter.acquireSendSlot(ctx, outgoing.URL.Hostname())
	if err != nil {
		return err
	}
	defer release()
	s.signRequest(outgoing, request)
	response, err := s.client.Do(outgoing)
	if err != nil {
		return fmt.Errorf("sending webhook: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, responseDiscardLimit))
	response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return &DeliveryError{Status: response.StatusCode}
	}
	return nil
}

func (s *Sender) signRequest(outgoing *http.Request, request alerting.WebhookRequest) {
	timestamp := s.clock.Now().Unix()
	outgoing.Header.Set("Content-Type", "application/json")
	outgoing.Header.Set("User-Agent", userAgent)
	outgoing.Header.Set("Radar-Delivery-ID", request.DeliveryID)
	outgoing.Header.Set("Radar-Signature", "t="+strconv.FormatInt(timestamp, 10)+","+secret.SignPayload(request.Secret, timestamp, request.Payload))
}

type hostState struct {
	slots chan struct{}
	sends []time.Time
}

type hostLimiter struct {
	mutex sync.Mutex
	hosts map[string]*hostState
	clock senderClock
}

func newHostLimiter(clock senderClock) *hostLimiter {
	return &hostLimiter{hosts: map[string]*hostState{}, clock: clock}
}

func (l *hostLimiter) acquireSendSlot(ctx context.Context, host string) (func(), error) {
	state := l.findHostState(host)
	select {
	case state.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: %s has %d sends in flight", alerting.ErrHostBusy, host, hostConcurrency)
	}
	release := func() { <-state.slots }
	for wait := l.reserveSend(state); wait > 0; wait = l.reserveSend(state) {
		select {
		case <-l.clock.After(wait):
		case <-ctx.Done():
			release()
			return nil, fmt.Errorf("%w: %s reached %d sends per minute", alerting.ErrHostBusy, host, hostSendsPerWindow)
		}
	}
	return release, nil
}

func (l *hostLimiter) findHostState(host string) *hostState {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	state, found := l.hosts[host]
	if !found {
		state = &hostState{slots: make(chan struct{}, hostConcurrency)}
		l.hosts[host] = state
	}
	return state
}

func (l *hostLimiter) reserveSend(state *hostState) time.Duration {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	now := l.clock.Now()
	windowStart := now.Add(-hostWindow)
	for len(state.sends) > 0 && !state.sends[0].After(windowStart) {
		state.sends = state.sends[1:]
	}
	if len(state.sends) < hostSendsPerWindow {
		state.sends = append(state.sends, now)
		return 0
	}
	return state.sends[0].Sub(windowStart)
}
