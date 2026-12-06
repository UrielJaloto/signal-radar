package web

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
)

const authenticateHint = `Bearer realm="radar", ApiKey`

var errUnauthorized = errors.New("live credential no longer authorized")

type credentialKind int

const (
	sessionCredential credentialKind = iota
	bearerCredential
	keyCredential
)

type LiveAuthenticator interface {
	AuthenticateBearer(ctx context.Context, token string) (authentication.Principal, error)
	AuthenticateKey(ctx context.Context, token string) (authentication.Principal, error)
	AuthenticateSession(ctx context.Context, value string) (authentication.SessionPrincipal, error)
}

type LiveSubscriber interface {
	Subscribe(ctx context.Context, requester actor.Actor, input live.SubscribeInput) (live.Subscription, error)
	Unsubscribe(subscription live.Subscription)
}

type TickerFactory interface {
	NewTicker(duration time.Duration) (<-chan time.Time, func())
}

type LiveSettings struct {
	PublicHost          string
	ReauthorizeInterval time.Duration
	PingInterval        time.Duration
	WriteTimeout        time.Duration
}

type LiveDependencies struct {
	Authenticator LiveAuthenticator
	Subscriber    LiveSubscriber
	Tickers       TickerFactory
	IDs           IDGenerator
	Settings      LiveSettings
}

type LiveHandler struct {
	dependencies LiveDependencies
}

type liveCredential struct {
	kind  credentialKind
	value string
}

type liveSession struct {
	credential liveCredential
	tenantID   string
	requestID  string
	address    netip.Addr
}

type liveStream struct {
	handler      *LiveHandler
	socket       *websocket.Conn
	subscription live.Subscription
	session      liveSession
	pings        <-chan time.Time
	checks       <-chan time.Time
}

func NewLiveHandler(dependencies LiveDependencies) *LiveHandler {
	return &LiveHandler{dependencies: dependencies}
}

func (h *LiveHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	session, requester, isAdmitted := h.admitRequest(writer, request)
	if !isAdmitted {
		return
	}
	subscription, err := h.dependencies.Subscriber.Subscribe(request.Context(), requester, live.SubscribeInput{WatchIDs: request.URL.Query()["watch_id"]})
	if errors.Is(err, live.ErrTooManySubscriptions) {
		h.refuseSocket(writer, request)
		return
	}
	if err != nil {
		writeFailure(writer, err)
		return
	}
	defer h.dependencies.Subscriber.Unsubscribe(subscription)
	socket, err := h.acceptSocket(writer, request)
	if err != nil {
		return
	}
	defer socket.CloseNow()
	h.streamEvents(socket.CloseRead(request.Context()), socket, subscription, session)
}

func (h *LiveHandler) admitRequest(writer http.ResponseWriter, request *http.Request) (liveSession, actor.Actor, bool) {
	credential, isPresent := readCredential(request)
	if !isPresent {
		rejectUnauthenticated(writer)
		return liveSession{}, actor.Actor{}, false
	}
	principal, err := h.authenticate(request.Context(), credential)
	if err != nil {
		rejectAuthentication(writer, err)
		return liveSession{}, actor.Actor{}, false
	}
	session := liveSession{credential: credential, tenantID: principal.TenantID, requestID: resolveRequestID(request, h.dependencies.IDs), address: readClientAddress(request)}
	requester, err := buildActor(principal, session.requestID, session.address)
	if err != nil {
		http.Error(writer, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return liveSession{}, actor.Actor{}, false
	}
	return session, requester, true
}

func (h *LiveHandler) authenticate(ctx context.Context, credential liveCredential) (authentication.Principal, error) {
	authenticator := h.dependencies.Authenticator
	switch credential.kind {
	case bearerCredential:
		return authenticator.AuthenticateBearer(ctx, credential.value)
	case keyCredential:
		return authenticator.AuthenticateKey(ctx, credential.value)
	}
	session, err := authenticator.AuthenticateSession(ctx, credential.value)
	return session.Principal, err
}

func (h *LiveHandler) acceptSocket(writer http.ResponseWriter, request *http.Request) (*websocket.Conn, error) {
	controller := http.NewResponseController(writer)
	_ = controller.SetReadDeadline(time.Time{})
	_ = controller.SetWriteDeadline(time.Time{})
	return websocket.Accept(writer, request, &websocket.AcceptOptions{OriginPatterns: []string{h.dependencies.Settings.PublicHost}})
}

func (h *LiveHandler) refuseSocket(writer http.ResponseWriter, request *http.Request) {
	socket, err := h.acceptSocket(writer, request)
	if err != nil {
		return
	}
	_ = socket.Close(websocket.StatusTryAgainLater, "too many live connections")
}

func (h *LiveHandler) streamEvents(ctx context.Context, socket *websocket.Conn, subscription live.Subscription, session liveSession) {
	pings, stopPings := h.dependencies.Tickers.NewTicker(h.dependencies.Settings.PingInterval)
	defer stopPings()
	checks, stopChecks := h.dependencies.Tickers.NewTicker(h.dependencies.Settings.ReauthorizeInterval)
	defer stopChecks()
	current := &liveStream{handler: h, socket: socket, subscription: subscription, session: session, pings: pings, checks: checks}
	for {
		if status, reason, isEnded := findEnding(subscription); isEnded {
			_ = socket.Close(status, reason)
			return
		}
		if err := current.forwardNext(ctx); err != nil {
			return
		}
	}
}

func (s *liveStream) forwardNext(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.subscription.Done():
		return nil
	case payload := <-s.subscription.Events():
		return s.sendFrame(ctx, func(bounded context.Context) error { return s.socket.Write(bounded, websocket.MessageText, payload) })
	case <-s.pings:
		return s.sendFrame(ctx, s.socket.Ping)
	case <-s.checks:
		return s.reauthorizeCredential(ctx)
	}
}

func (s *liveStream) sendFrame(ctx context.Context, write func(context.Context) error) error {
	bounded, cancel := context.WithTimeout(ctx, s.handler.dependencies.Settings.WriteTimeout)
	defer cancel()
	return write(bounded)
}

func (s *liveStream) reauthorizeCredential(ctx context.Context) error {
	if s.handler.isStillAuthorized(ctx, s.session) {
		return nil
	}
	_ = s.socket.Close(websocket.StatusPolicyViolation, "unauthorized")
	return errUnauthorized
}

func (h *LiveHandler) isStillAuthorized(ctx context.Context, session liveSession) bool {
	principal, err := h.authenticate(ctx, session.credential)
	if err != nil {
		return resolveStatus(err) == http.StatusServiceUnavailable
	}
	if principal.TenantID != session.tenantID {
		return false
	}
	requester, err := buildActor(principal, session.requestID, session.address)
	return err == nil && requester.IsAllowed(tenant.PermissionReadSignals)
}

func findEnding(subscription live.Subscription) (websocket.StatusCode, string, bool) {
	select {
	case <-subscription.Done():
	default:
		return 0, "", false
	}
	if errors.Is(subscription.Err(), live.ErrSlowConsumer) {
		return websocket.StatusPolicyViolation, "slow consumer", true
	}
	return websocket.StatusGoingAway, "subscription ended", true
}

func readCredential(request *http.Request) (liveCredential, bool) {
	scheme, value, _ := strings.Cut(request.Header.Get("Authorization"), " ")
	switch {
	case strings.EqualFold(scheme, "Bearer") && value != "":
		return liveCredential{kind: bearerCredential, value: value}, true
	case strings.EqualFold(scheme, "ApiKey") && value != "":
		return liveCredential{kind: keyCredential, value: value}, true
	}
	cookie, err := request.Cookie(sessionCookieName)
	if err != nil || cookie.Value == "" {
		return liveCredential{}, false
	}
	return liveCredential{kind: sessionCredential, value: cookie.Value}, true
}

func rejectAuthentication(writer http.ResponseWriter, err error) {
	if resolveStatus(err) == http.StatusServiceUnavailable {
		writeFailure(writer, err)
		return
	}
	rejectUnauthenticated(writer)
}

func rejectUnauthenticated(writer http.ResponseWriter) {
	writer.Header().Set("WWW-Authenticate", authenticateHint)
	http.Error(writer, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
}
