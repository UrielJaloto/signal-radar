package rest

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

type fakeKeys struct {
	issued  access.IssueKeyInput
	revoked string
	failure error
}

var sampleKey = access.KeyOutput{ID: "k-1", Name: "ci", Scopes: []string{"watches:read"}, CreatedAt: testInstant, LastUsedAt: testInstant}

func (f *fakeKeys) IssueKey(_ context.Context, _ actor.Actor, input access.IssueKeyInput) (access.IssuedKey, error) {
	f.issued = input
	return access.IssuedKey{Key: sampleKey, Token: "rk_secret"}, f.failure
}

func (f *fakeKeys) RevokeKey(_ context.Context, _ actor.Actor, keyID string) error {
	f.revoked = keyID
	return f.failure
}

func (f *fakeKeys) ListKeys(context.Context, actor.Actor, access.PageInput) (access.KeyPage, error) {
	return access.KeyPage{Keys: []access.KeyOutput{sampleKey}}, f.failure
}

func (f *fakeKeys) ListAudit(context.Context, actor.Actor, access.PageInput) (access.AuditPage, error) {
	return access.AuditPage{Entries: []access.AuditOutput{{ID: "a-1", Action: "watch.created", OccurredAt: testInstant}}}, f.failure
}

func TestKeyHandler_IssueKey_TokenShownOnce(t *testing.T) {
	keys := &fakeKeys{}
	handler := NewKeyHandler(keys)
	issued := serve(http.HandlerFunc(handler.IssueKey), resourceRequest(t, http.MethodPost, "/v1/api-keys", `{"name":"ci","scopes":["watches:read"]}`))
	if issued.Code != http.StatusCreated || !strings.Contains(issued.Body.String(), `"token":"rk_secret"`) || keys.issued.Name != "ci" {
		t.Fatalf("issue = %d %s", issued.Code, issued.Body.String())
	}
	listed := serve(http.HandlerFunc(handler.ListKeys), resourceRequest(t, http.MethodGet, "/v1/api-keys", ""))
	if listed.Code != http.StatusOK || strings.Contains(listed.Body.String(), "token") || !strings.Contains(listed.Body.String(), "last_used_at") || strings.Contains(listed.Body.String(), "revoked_at") {
		t.Fatalf("list = %d %s", listed.Code, listed.Body.String())
	}
}

func TestKeyHandler_RevokeAndErrors(t *testing.T) {
	keys := &fakeKeys{}
	handler := NewKeyHandler(keys)
	if response := serve(http.HandlerFunc(handler.RevokeKey), withPathValue(resourceRequest(t, http.MethodDelete, "/v1/api-keys/k-1", ""), "id", "k-1")); response.Code != http.StatusNoContent || keys.revoked != "k-1" {
		t.Fatalf("revoke = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.IssueKey), resourceRequest(t, http.MethodPost, "/v1/api-keys", `nope`)); response.Code != http.StatusBadRequest {
		t.Fatalf("bad issue = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.ListKeys), resourceRequest(t, http.MethodGet, "/v1/api-keys?limit=x", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("bad list = %d", response.Code)
	}
	keys.failure = apikey.ErrAlreadyRevoked
	if response := serve(http.HandlerFunc(handler.RevokeKey), resourceRequest(t, http.MethodDelete, "/v1/api-keys/k-1", "")); response.Code != http.StatusConflict {
		t.Fatalf("revoked twice = %d", response.Code)
	}
	keys.failure = apikey.ErrUnknownScope
	if response := serve(http.HandlerFunc(handler.IssueKey), resourceRequest(t, http.MethodPost, "/v1/api-keys", `{"name":"ci","scopes":["root"]}`)); response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("unknown scope = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.ListKeys), resourceRequest(t, http.MethodGet, "/v1/api-keys", "")); response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("list failure = %d", response.Code)
	}
}
