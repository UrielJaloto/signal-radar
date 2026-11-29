package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/netip"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
)

const livePattern = "GET /v1/live"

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
	r := &router{dependencies: dependencies, serveMux: http.NewServeMux(), shedding: make(chan struct{}, sheddingCapacity)}
	r.serveMux.Handle(livePattern, dependencies.WrapRoute(livePattern, r.protect(livePattern, dependencies.Live)))
	r.registerResources()
	var handler http.Handler = r.serveMux
	for _, wrap := range []func(http.Handler) http.Handler{
		r.limitRequestTime, r.limitByAddress, r.shedLoad, setSecurityHeaders, r.logRequest, r.assignRequestID, r.recoverPanic,
	} {
		handler = wrap(handler)
	}
	return handler
}

func (r *router) handleResource(pattern string, handler http.HandlerFunc) {
	r.serveMux.Handle(pattern, r.dependencies.WrapRoute(pattern, r.protect(pattern, handler)))
}

func (r *router) protect(pattern string, handler http.Handler) http.Handler {
	return r.authenticate(r.recordKeyUse(r.limitByPrincipal(r.replayIdempotent(pattern, handler))))
}

type contextKey int

const (
	requestIDKey contextKey = iota
	actorKey
	clientAddressKey
)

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

func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}

type HandlerSet struct{}

func (r *router) registerResources() {}
