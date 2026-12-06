package rest

import (
	"context"
	"log/slog"
	"net/http"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
)

const (
	livePattern = "GET /v1/live"
	sitePattern = "/"
)

type nowReader interface {
	Now() time.Time
}

type RouterSettings struct {
	RequestTimeout time.Duration
	TrustedProxies []netip.Prefix
}

type GuardDependencies struct {
	Authenticator Authenticator
	KeyUses       KeyUseRecorder
	Limiter       RateLimiter
	LoginLimiter  RateLimiter
	Idempotency   IdempotencyExecutor
}

type RouterDependencies struct {
	Guards    GuardDependencies
	Handlers  HandlerSet
	Live      http.Handler
	Site      http.Handler
	Logger    *slog.Logger
	Clock     nowReader
	Settings  RouterSettings
	WrapRoute func(pattern string, handler http.Handler) http.Handler
}

type router struct {
	dependencies RouterDependencies
	serveMux          *http.ServeMux
	shedding     chan struct{}
}

func NewRouter(dependencies RouterDependencies) http.Handler {
	routes := &router{dependencies: dependencies, serveMux: http.NewServeMux(), shedding: make(chan struct{}, sheddingCapacity)}
	routes.serveMux.Handle(livePattern, dependencies.WrapRoute(livePattern, dependencies.Live))
	routes.serveMux.Handle(sitePattern, dependencies.WrapRoute(sitePattern, dependencies.Site))
	routes.registerResources()
	var handler http.Handler = routes.serveMux
	for _, wrap := range []func(http.Handler) http.Handler{
		routes.limitRequestTime, routes.limitByAddress, routes.shedLoad, setSecurityHeaders, routes.logRequest, routes.assignRequestID, routes.recoverPanic,
	} {
		handler = wrap(handler)
	}
	return handler
}

func (r *router) handleResource(pattern string, handler http.HandlerFunc) {
	r.serveMux.Handle(pattern, r.dependencies.WrapRoute(pattern, r.protectRoute(pattern, handler)))
}

func (r *router) protectRoute(pattern string, handler http.Handler) http.Handler {
	return r.authenticate(r.recordKeyUse(r.limitByPrincipal(r.replayIdempotent(pattern, handler))))
}

type contextKey int

const (
	requestIDKey contextKey = iota
	actorKey
	clientAddressKey
	failureKey
)

type failureRecord struct {
	cause atomic.Pointer[error]
}

func recordFailure(ctx context.Context, err error) {
	if record, isTracked := ctx.Value(failureKey).(*failureRecord); isTracked {
		record.cause.Store(&err)
	}
}

func (r *failureRecord) Cause() error {
	if cause := r.cause.Load(); cause != nil {
		return *cause
	}
	return nil
}

func readRequestID(ctx context.Context) string {
	requestID, _ := ctx.Value(requestIDKey).(string)
	return requestID
}

func readActor(ctx context.Context) actor.Actor {
	requester, _ := ctx.Value(actorKey).(actor.Actor)
	return requester
}

func readClientAddress(ctx context.Context) netip.Addr {
	address, _ := ctx.Value(clientAddressKey).(netip.Addr)
	return address
}

func isLiveRequest(request *http.Request) bool {
	return request.Method == http.MethodGet && request.URL.Path == "/v1/live"
}
