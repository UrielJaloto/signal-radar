package rest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"net/http"
	"net/netip"
	"regexp"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	sheddingCapacity = 512
	loginPathPrefix  = "/auth/"
)

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9-]{8,64}$`)

var securityHeaders = map[string]string{
	"Content-Security-Policy":   "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
	"Strict-Transport-Security": "max-age=31536000; includeSubDomains",
	"X-Content-Type-Options":    "nosniff",
	"Referrer-Policy":           "no-referrer",
}

type RateLimiter interface {
	TakeToken(ctx context.Context, key string) (bool, time.Duration, error)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (r *router) recoverPanic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				r.dependencies.Logger.ErrorContext(request.Context(), "handler panicked", "panic", fmt.Sprint(recovered), "stack", string(debug.Stack()))
				writeProblem(writer, request, resolveProblem(fmt.Errorf("panic: %v", recovered)))
			}
		}()
		next.ServeHTTP(writer, request)
	})
}

func (r *router) assignRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requestID := request.Header.Get("X-Request-ID")
		if !requestIDPattern.MatchString(requestID) {
			requestID = generateRequestID()
		}
		writer.Header().Set("X-Request-ID", requestID)
		ctx := context.WithValue(request.Context(), requestIDKey, requestID)
		ctx = context.WithValue(ctx, clientAddressKey, resolveClientAddress(request, r.dependencies.Settings.TrustedProxies))
		next.ServeHTTP(writer, request.WithContext(ctx))
	})
}

func generateRequestID() string {
	raw := make([]byte, 16)
	_, _ = rand.Read(raw)
	return hex.EncodeToString(raw)
}

func (r *router) logRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		started, failure := r.dependencies.Clock.Now(), &failureRecord{}
		recorder := &statusWriter{ResponseWriter: writer, status: http.StatusOK}
		next.ServeHTTP(recorder, request.WithContext(context.WithValue(request.Context(), failureKey, failure)))
		attributes := []any{
			"method", request.Method, "path", request.URL.Path, "status", recorder.status,
			"duration", r.dependencies.Clock.Now().Sub(started), "request_id", readRequestID(request.Context()),
		}
		if cause := failure.Cause(); cause != nil {
			r.dependencies.Logger.ErrorContext(request.Context(), "request failed", append(attributes, "error", cause.Error())...)
			return
		}
		r.dependencies.Logger.InfoContext(request.Context(), "request served", attributes...)
	})
}

func setSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		for name, value := range securityHeaders {
			writer.Header().Set(name, value)
		}
		next.ServeHTTP(writer, request)
	})
}

func (r *router) shedLoad(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if isLiveRequest(request) {
			next.ServeHTTP(writer, request)
			return
		}
		select {
		case r.shedding <- struct{}{}:
			defer func() { <-r.shedding }()
			next.ServeHTTP(writer, request)
		default:
			writer.Header().Set("Retry-After", "1")
			writeProblem(writer, request, Problem{Status: http.StatusServiceUnavailable, Title: http.StatusText(http.StatusServiceUnavailable), Detail: "server overloaded"})
		}
	})
}

func (r *router) limitByAddress(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		limiter := r.dependencies.Guards.Limiter
		if strings.HasPrefix(request.URL.Path, loginPathPrefix) {
			limiter = r.dependencies.Guards.LoginLimiter
		}
		if takeToken(writer, request, limiter, "ip:"+readClientAddress(request.Context()).String()) {
			next.ServeHTTP(writer, request)
		}
	})
}

func (r *router) limitByPrincipal(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requester := readActor(request.Context())
		key := "user:" + requester.UserID()
		if requester.IsAPIKey() {
			key = "key:" + requester.APIKeyID()
		}
		if takeToken(writer, request, r.dependencies.Guards.Limiter, key) {
			next.ServeHTTP(writer, request)
		}
	})
}

func takeToken(writer http.ResponseWriter, request *http.Request, limiter RateLimiter, key string) bool {
	isAllowed, retryAfter, err := limiter.TakeToken(request.Context(), key)
	if err != nil {
		writeError(writer, request, fmt.Errorf("rate limiting: %w", err))
		return false
	}
	if !isAllowed {
		writer.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(retryAfter.Seconds()))))
		writeProblem(writer, request, Problem{Status: http.StatusTooManyRequests, Title: http.StatusText(http.StatusTooManyRequests), Detail: "rate limit exceeded"})
	}
	return isAllowed
}

func (r *router) limitRequestTime(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if isLiveRequest(request) {
			next.ServeHTTP(writer, request)
			return
		}
		ctx, cancel := context.WithTimeout(request.Context(), r.dependencies.Settings.RequestTimeout)
		defer cancel()
		next.ServeHTTP(writer, request.WithContext(ctx))
	})
}

func resolveClientAddress(request *http.Request, trustedProxies []netip.Prefix) netip.Addr {
	peer, err := netip.ParseAddrPort(request.RemoteAddr)
	if err != nil {
		return netip.Addr{}
	}
	address := peer.Addr().Unmap()
	forwarded := strings.Split(request.Header.Get("X-Forwarded-For"), ",")
	for index := len(forwarded) - 1; index >= 0 && isTrusted(address, trustedProxies); index-- {
		hop, err := netip.ParseAddr(strings.TrimSpace(forwarded[index]))
		if err != nil {
			break
		}
		address = hop.Unmap()
	}
	return address
}

func isTrusted(address netip.Addr, trustedProxies []netip.Prefix) bool {
	return slices.ContainsFunc(trustedProxies, func(prefix netip.Prefix) bool { return prefix.Contains(address) })
}
