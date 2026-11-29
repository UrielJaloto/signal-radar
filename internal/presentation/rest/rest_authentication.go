package rest

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/authentication"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
)

const (
	sessionCookieName = "radar_session"
	csrfHeaderName    = "X-CSRF-Token"
	authenticateHint  = `Bearer realm="radar", ApiKey`
)

type Authenticator interface {
	AuthenticateBearer(ctx context.Context, token string) (authentication.Principal, error)
	AuthenticateKey(ctx context.Context, token string) (authentication.Principal, error)
	AuthenticateSession(ctx context.Context, value string) (authentication.SessionPrincipal, error)
}

type KeyUseRecorder interface {
	RecordKeyUse(ctx context.Context, input access.KeyUseInput) error
}

func (r *router) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requester, err := r.resolveActor(request)
		if err == nil {
			next.ServeHTTP(writer, request.WithContext(context.WithValue(request.Context(), actorKey, requester)))
			return
		}
		problem := resolveProblem(err)
		if problem.Status == http.StatusUnauthorized {
			writer.Header().Set("WWW-Authenticate", authenticateHint)
		}
		writeProblem(writer, request, problem)
	})
}

func (r *router) resolveActor(request *http.Request) (actor.Actor, error) {
	principal, err := r.findPrincipal(request)
	if err != nil {
		return actor.Actor{}, err
	}
	return buildActor(request.Context(), principal)
}

func (r *router) findPrincipal(request *http.Request) (authentication.Principal, error) {
	authenticator := r.dependencies.Guards.Authenticator
	scheme, credential, _ := strings.Cut(request.Header.Get("Authorization"), " ")
	switch {
	case strings.EqualFold(scheme, "Bearer") && credential != "":
		principal, err := authenticator.AuthenticateBearer(request.Context(), credential)
		if errors.Is(err, membership.ErrMemberNotFound) {
			return authentication.Principal{}, errUnknownMember
		}
		return principal, err
	case strings.EqualFold(scheme, "ApiKey") && credential != "":
		return authenticator.AuthenticateKey(request.Context(), credential)
	}
	cookie, err := request.Cookie(sessionCookieName)
	if err != nil {
		return authentication.Principal{}, errMissingCredentials
	}
	return r.authenticateSession(request, cookie.Value)
}

func (r *router) authenticateSession(request *http.Request, value string) (authentication.Principal, error) {
	session, err := r.dependencies.Guards.Authenticator.AuthenticateSession(request.Context(), value)
	if err != nil {
		return authentication.Principal{}, err
	}
	if isUnsafeMethod(request.Method) && subtle.ConstantTimeCompare([]byte(request.Header.Get(csrfHeaderName)), []byte(session.CSRFToken)) != 1 {
		return authentication.Principal{}, errCSRFMismatch
	}
	return session.Principal, nil
}

func buildActor(ctx context.Context, principal authentication.Principal) (actor.Actor, error) {
	requestID, address := readRequestID(ctx), readClientAddress(ctx)
	if principal.APIKeyID != "" {
		return actor.NewKeyActor(actor.KeyInput{
			TenantID: principal.TenantID, APIKeyID: principal.APIKeyID, RequestID: requestID, Scopes: principal.Scopes, ClientAddress: address,
		})
	}
	return actor.NewUserActor(actor.UserInput{
		TenantID: principal.TenantID, UserID: principal.UserID, Email: principal.Email, Role: principal.Role,
		RequestID: requestID, ClientAddress: address,
	})
}

func isUnsafeMethod(method string) bool {
	return method != http.MethodGet && method != http.MethodHead && method != http.MethodOptions
}

func (r *router) recordKeyUse(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requester := readActor(request.Context())
		if requester.IsAPIKey() {
			input := access.KeyUseInput{TenantID: requester.TenantID(), KeyID: requester.APIKeyID()}
			if err := r.dependencies.Guards.KeyUses.RecordKeyUse(request.Context(), input); err != nil {
				r.dependencies.Logger.WarnContext(request.Context(), "recording key use failed", "key_id", input.KeyID, "error", err)
			}
		}
		next.ServeHTTP(writer, request)
	})
}
