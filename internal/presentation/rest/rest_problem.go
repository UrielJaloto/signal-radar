package rest

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

const unavailableRetryAfter = "5"

var (
	errMalformedJSON         = errors.New("malformed json body")
	errInvalidParameter      = errors.New("invalid parameter")
	errUnsupportedMediaType  = errors.New("content type must be application/json")
	errBodyTooLarge          = errors.New("request body larger than 64 KiB")
	errMissingCredentials    = errors.New("missing credentials")
	errUnknownMember         = errors.New("user is not a member of any tenant")
	errCSRFMismatch          = errors.New("csrf token mismatch")
	errServerFailure         = errors.New("handler answered a server error")
	errInvalidIdempotencyKey = idempotency.ErrInvalidKey
)

type Problem struct {
	Status int
	Title  string
	Detail string
}

type problemBody struct {
	Type      string `json:"type"`
	Title     string `json:"title"`
	Status    int    `json:"status"`
	Detail    string `json:"detail,omitempty"`
	RequestID string `json:"request_id"`
}

type unavailableError interface {
	Unavailable() bool
}

type problemRule struct {
	status     int
	sentinels  []error
	isMatching func(error) bool
}

var problemRules = []problemRule{
	{status: http.StatusBadRequest, sentinels: []error{
		errMalformedJSON, errInvalidParameter, page.ErrInvalidLimit, page.ErrInvalidCursor, errInvalidIdempotencyKey,
		target.ErrInvalidTarget, target.ErrUnknownFormat, discovery.ErrInvalidFilter,
	}},
	{status: http.StatusUnauthorized, sentinels: []error{
		errMissingCredentials, errUnknownMember, access.ErrInvalidCredentials, apikey.ErrMalformedToken, signin.ErrInvalidToken,
		signin.ErrInvalidSession, signin.ErrSessionExpired, signin.ErrSessionRevoked,
	}},
	{status: http.StatusForbidden, sentinels: []error{
		errCSRFMismatch, access.ErrForbidden, catalog.ErrForbidden, rulebook.ErrForbidden, insight.ErrForbidden, live.ErrForbidden,
		membership.ErrForbidden, membership.ErrEmailNotVerified, discovery.ErrForbidden,
	}},
	{status: http.StatusNotFound, sentinels: []error{
		catalog.ErrWatchNotFound, rulebook.ErrWatchNotFound, rulebook.ErrRuleNotFound, insight.ErrWatchNotFound, insight.ErrRuleNotFound,
		insight.ErrSignalNotFound, access.ErrKeyNotFound, membership.ErrMemberNotFound, live.ErrWatchNotFound, discovery.ErrUnknownTarget,
	}},
	{status: http.StatusConflict, sentinels: []error{idempotency.ErrKeyReused, membership.ErrMemberExists, membership.ErrLastOwner, watch.ErrDuplicateName, apikey.ErrAlreadyRevoked, discovery.ErrTargetExists, target.ErrInvalidTargetTransition}},
	{status: http.StatusRequestEntityTooLarge, sentinels: []error{errBodyTooLarge}},
	{status: http.StatusUnsupportedMediaType, sentinels: []error{errUnsupportedMediaType}},
	{status: http.StatusUnprocessableEntity, sentinels: []error{
		watch.ErrInvalidQuery, watch.ErrInvalidWatchName, watch.ErrInvalidSource, watch.ErrInvalidLanguage, alert.ErrInvalidKind,
		alert.ErrInvalidFilter, alert.ErrInvalidRule, alert.ErrBlockedDestination, apikey.ErrUnknownScope, apikey.ErrNoScope,
		apikey.ErrInvalidKeyName, tenant.ErrInvalidEmail, tenant.ErrInvalidRole, trend.ErrInvalidWindow, insight.ErrInvalidPeriod, insight.ErrMissingWatch,
		insight.ErrInvalidStatus, live.ErrTooManyWatches, catalog.ErrWatchLimitReached, rulebook.ErrRuleLimitReached,
	}},
	{status: http.StatusServiceUnavailable, sentinels: []error{signin.ErrProviderUnavailable}, isMatching: isUnavailable},
}

func isUnavailable(err error) bool {
	var unavailable unavailableError
	return errors.As(err, &unavailable) && unavailable.Unavailable()
}

func resolveProblem(err error) Problem {
	for _, rule := range problemRules {
		isKnown := slices.ContainsFunc(rule.sentinels, func(sentinel error) bool { return errors.Is(err, sentinel) })
		if isKnown || (rule.isMatching != nil && rule.isMatching(err)) {
			return Problem{Status: rule.status, Title: http.StatusText(rule.status), Detail: err.Error()}
		}
	}
	return Problem{Status: http.StatusInternalServerError, Title: http.StatusText(http.StatusInternalServerError)}
}

func writeProblem(writer http.ResponseWriter, request *http.Request, problem Problem) {
	header := writer.Header()
	if problem.Status == http.StatusServiceUnavailable && header.Get("Retry-After") == "" {
		header.Set("Retry-After", unavailableRetryAfter)
	}
	header.Set("Content-Type", "application/problem+json")
	writer.WriteHeader(problem.Status)
	body := problemBody{Type: "about:blank", Title: problem.Title, Status: problem.Status, Detail: problem.Detail, RequestID: readRequestID(request.Context())}
	_ = json.NewEncoder(writer).Encode(body)
}

func writeError(writer http.ResponseWriter, request *http.Request, err error) {
	problem := resolveProblem(err)
	if problem.Status >= http.StatusInternalServerError {
		recordFailure(request.Context(), err)
	}
	writeProblem(writer, request, problem)
}
