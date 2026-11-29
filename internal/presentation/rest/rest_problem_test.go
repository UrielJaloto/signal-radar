package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

func TestResolveProblem_Table(t *testing.T) {
	expected := map[int][]error{
		http.StatusBadRequest: {errMalformedJSON, errInvalidParameter, page.ErrInvalidLimit, page.ErrInvalidCursor, idempotency.ErrInvalidKey},
		http.StatusUnauthorized: {errMissingCredentials, errUnknownMember, access.ErrInvalidCredentials, apikey.ErrMalformedToken, signin.ErrInvalidToken,
			signin.ErrInvalidSession, signin.ErrSessionExpired, signin.ErrSessionRevoked},
		http.StatusForbidden: {errCSRFMismatch, access.ErrForbidden, catalog.ErrForbidden, rulebook.ErrForbidden, insight.ErrForbidden, live.ErrForbidden,
			membership.ErrForbidden, membership.ErrEmailNotVerified},
		http.StatusNotFound: {catalog.ErrWatchNotFound, rulebook.ErrWatchNotFound, rulebook.ErrRuleNotFound, insight.ErrWatchNotFound,
			insight.ErrRuleNotFound, access.ErrKeyNotFound, membership.ErrMemberNotFound, live.ErrWatchNotFound},
		http.StatusConflict:              {idempotency.ErrKeyReused, membership.ErrMemberExists, membership.ErrLastOwner, watch.ErrDuplicateName, apikey.ErrAlreadyRevoked},
		http.StatusRequestEntityTooLarge: {errBodyTooLarge},
		http.StatusUnsupportedMediaType:  {errUnsupportedMediaType},
		http.StatusUnprocessableEntity: {watch.ErrInvalidQuery, watch.ErrInvalidWatchName, watch.ErrInvalidSource, watch.ErrInvalidLanguage,
			alert.ErrInvalidKind, alert.ErrInvalidFilter, alert.ErrInvalidRule, alert.ErrBlockedDestination, apikey.ErrUnknownScope,
			apikey.ErrNoScope, apikey.ErrInvalidKeyName, tenant.ErrInvalidEmail, tenant.ErrInvalidRole, trend.ErrInvalidWindow,
			insight.ErrInvalidPeriod, live.ErrTooManyWatches, catalog.ErrWatchLimitReached, rulebook.ErrRuleLimitReached},
		http.StatusServiceUnavailable: {signin.ErrProviderUnavailable},
	}
	for status, sentinels := range expected {
		for _, sentinel := range sentinels {
			if problem := resolveProblem(fmt.Errorf("wrapped: %w", sentinel)); problem.Status != status || problem.Detail == "" {
				t.Fatalf("%v resolved to %+v, want %d", sentinel, problem, status)
			}
		}
	}
	if problem := resolveProblem(errPlain); problem.Status != http.StatusInternalServerError || problem.Detail != "" || problem.Title != "Internal Server Error" {
		t.Fatalf("plain error = %+v", problem)
	}
}

type unavailableFailure struct {
	isUnavailable bool
}

func (f unavailableFailure) Error() string {
	return "dependency down"
}

func (f unavailableFailure) Unavailable() bool {
	return f.isUnavailable
}

func TestResolveProblem_Unavailable(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/watches", nil)
	writeError(recorder, request, fmt.Errorf("reading: %w", unavailableFailure{isUnavailable: true}))
	if recorder.Code != http.StatusServiceUnavailable || recorder.Header().Get("Retry-After") != "5" || recorder.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("response = %d %v", recorder.Code, recorder.Header())
	}
	var body problemBody
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil || body.Status != 503 || body.Type != "about:blank" {
		t.Fatalf("body = %s", recorder.Body.String())
	}
	if problem := resolveProblem(unavailableFailure{}); problem.Status != http.StatusInternalServerError {
		t.Fatalf("available failure = %+v", problem)
	}
	if !errors.Is(errInvalidIdempotencyKey, idempotency.ErrInvalidKey) {
		t.Fatal("idempotency key sentinel")
	}
}
