package rest

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

type fakeRuleBook struct {
	created rulebook.CreateRuleInput
	updated rulebook.UpdateRuleInput
	deleted string
	failure error
}

var sampleRule = rulebook.RuleOutput{ID: "r-1", WatchID: "w-1", Kind: "webhook", Destination: "https://hooks.example.com/x", Filters: alert.Filters{Topic: "go"}, IsEnabled: true}

func (f *fakeRuleBook) CreateRule(_ context.Context, _ actor.Actor, input rulebook.CreateRuleInput) (rulebook.CreatedRule, error) {
	f.created = input
	return rulebook.CreatedRule{Rule: sampleRule, Secret: "whsec_1"}, f.failure
}

func (f *fakeRuleBook) UpdateRule(_ context.Context, _ actor.Actor, input rulebook.UpdateRuleInput) (rulebook.RuleOutput, error) {
	f.updated = input
	return sampleRule, f.failure
}

func (f *fakeRuleBook) DeleteRule(_ context.Context, _ actor.Actor, ruleID string) error {
	f.deleted = ruleID
	return f.failure
}

func (f *fakeRuleBook) FindRule(context.Context, actor.Actor, string) (rulebook.RuleOutput, error) {
	return sampleRule, f.failure
}

func (f *fakeRuleBook) ListRules(context.Context, actor.Actor, rulebook.PageInput) (rulebook.RulePage, error) {
	return rulebook.RulePage{Rules: []rulebook.RuleOutput{sampleRule}}, f.failure
}

func TestRuleHandler_CreateRule_SecretShownOnce(t *testing.T) {
	rules := &fakeRuleBook{}
	handler := NewRuleHandler(rules)
	created := serve(http.HandlerFunc(handler.CreateRule), resourceRequest(t, http.MethodPost, "/v1/alert-rules", `{"watch_id":"w-1","kind":"webhook","destination":"https://hooks.example.com/x","filters":{"topic":"go"}}`))
	if created.Code != http.StatusCreated || !strings.Contains(created.Body.String(), `"secret":"whsec_1"`) || rules.created.Filters.Topic != "go" {
		t.Fatalf("create = %d %s", created.Code, created.Body.String())
	}
	found := serve(http.HandlerFunc(handler.FindRule), withPathValue(resourceRequest(t, http.MethodGet, "/v1/alert-rules/r-1", ""), "id", "r-1"))
	if found.Code != http.StatusOK || strings.Contains(found.Body.String(), "secret") {
		t.Fatalf("find = %d %s", found.Code, found.Body.String())
	}
}

func TestRuleHandler_CreateRule_BlockedDestination(t *testing.T) {
	rules := &fakeRuleBook{failure: alert.ErrBlockedDestination}
	handler := http.HandlerFunc(NewRuleHandler(rules).CreateRule)
	if response := serve(handler, resourceRequest(t, http.MethodPost, "/v1/alert-rules", `{"watch_id":"w-1","kind":"webhook","destination":"http://127.0.0.1"}`)); response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("blocked = %d", response.Code)
	}
	if response := serve(handler, resourceRequest(t, http.MethodPost, "/v1/alert-rules", `{"extra":1}`)); response.Code != http.StatusBadRequest {
		t.Fatalf("unknown field = %d", response.Code)
	}
}

func TestRuleHandler_UpdateListDelete(t *testing.T) {
	rules := &fakeRuleBook{}
	handler := NewRuleHandler(rules)
	response := serve(http.HandlerFunc(handler.UpdateRule), withPathValue(resourceRequest(t, http.MethodPatch, "/v1/alert-rules/r-1", `{"filters":{"sentiment":"negative"},"is_enabled":false}`), "id", "r-1"))
	if response.Code != http.StatusOK || rules.updated.Filters.Sentiment != "negative" || *rules.updated.IsEnabled || rules.updated.Destination != nil {
		t.Fatalf("update = %d, input = %+v", response.Code, rules.updated)
	}
	serve(http.HandlerFunc(handler.UpdateRule), resourceRequest(t, http.MethodPatch, "/v1/alert-rules/r-1", `{"destination":"https://x.example.com"}`))
	if rules.updated.Filters != nil {
		t.Fatalf("filters set without body field: %+v", rules.updated)
	}
	if response := serve(http.HandlerFunc(handler.ListRules), resourceRequest(t, http.MethodGet, "/v1/alert-rules", "")); response.Code != http.StatusOK {
		t.Fatalf("list = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.DeleteRule), withPathValue(resourceRequest(t, http.MethodDelete, "/v1/alert-rules/r-1", ""), "id", "r-1")); response.Code != http.StatusNoContent || rules.deleted != "r-1" {
		t.Fatalf("delete = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.UpdateRule), resourceRequest(t, http.MethodPatch, "/v1/alert-rules/r-1", `{`)); response.Code != http.StatusBadRequest {
		t.Fatalf("bad update = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.ListRules), resourceRequest(t, http.MethodGet, "/v1/alert-rules?limit=x", "")); response.Code != http.StatusBadRequest {
		t.Fatalf("bad list = %d", response.Code)
	}
	rules.failure = rulebook.ErrRuleNotFound
	calls := []func() int{
		func() int {
			return serve(http.HandlerFunc(handler.UpdateRule), resourceRequest(t, http.MethodPatch, "/x", `{}`)).Code
		},
		func() int {
			return serve(http.HandlerFunc(handler.ListRules), resourceRequest(t, http.MethodGet, "/x", "")).Code
		},
		func() int {
			return serve(http.HandlerFunc(handler.FindRule), resourceRequest(t, http.MethodGet, "/x", "")).Code
		},
		func() int {
			return serve(http.HandlerFunc(handler.DeleteRule), resourceRequest(t, http.MethodDelete, "/x", "")).Code
		},
	}
	for index, call := range calls {
		if status := call(); status != http.StatusNotFound {
			t.Fatalf("call %d = %d", index, status)
		}
	}
}
