package rest

import (
	"net/http"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

func TestAuditHandler_ListAudit_Viewer(t *testing.T) {
	audit := &fakeKeys{}
	handler := http.HandlerFunc(NewAuditHandler(audit).ListAudit)
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/audit", "")); response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"action":"watch.created"`) {
		t.Fatalf("owner = %d %s", response.Code, response.Body.String())
	}
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/audit?limit=x", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("bad limit = %d", response.Code)
	}
	audit.failure = access.ErrForbidden
	if response := serve(handler, resourceRequest(t, http.MethodGet, "/v1/audit", "")); response.Code != http.StatusForbidden {
		t.Fatalf("viewer = %d", response.Code)
	}
}
