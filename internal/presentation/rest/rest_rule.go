package rest

import (
	"context"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

type RuleBook interface {
	CreateRule(ctx context.Context, requester actor.Actor, input rulebook.CreateRuleInput) (rulebook.CreatedRule, error)
	UpdateRule(ctx context.Context, requester actor.Actor, input rulebook.UpdateRuleInput) (rulebook.RuleOutput, error)
	DeleteRule(ctx context.Context, requester actor.Actor, ruleID string) error
	FindRule(ctx context.Context, requester actor.Actor, ruleID string) (rulebook.RuleOutput, error)
	ListRules(ctx context.Context, requester actor.Actor, input rulebook.PageInput) (rulebook.RulePage, error)
}

type RuleHandler struct {
	rules RuleBook
}

func NewRuleHandler(rules RuleBook) *RuleHandler {
	return &RuleHandler{rules: rules}
}

type ruleFiltersBody struct {
	IsJobPostingOnly bool   `json:"is_job_posting_only"`
	Sentiment        string `json:"sentiment"`
	Topic            string `json:"topic"`
}

func (b ruleFiltersBody) toFilters() alert.Filters {
	return alert.Filters{IsJobPostingOnly: b.IsJobPostingOnly, Sentiment: b.Sentiment, Topic: b.Topic}
}

type createRuleRequest struct {
	WatchID     string          `json:"watch_id"`
	Kind        string          `json:"kind"`
	Destination string          `json:"destination"`
	Filters     ruleFiltersBody `json:"filters"`
}

type updateRuleRequest struct {
	Destination *string          `json:"destination"`
	Filters     *ruleFiltersBody `json:"filters"`
	IsEnabled   *bool            `json:"is_enabled"`
}

func (h *RuleHandler) CreateRule(writer http.ResponseWriter, request *http.Request) {
	var body createRuleRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	input := rulebook.CreateRuleInput{WatchID: body.WatchID, Kind: body.Kind, Destination: body.Destination, Filters: body.Filters.toFilters()}
	created, err := h.rules.CreateRule(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeCreated(writer, "/v1/alert-rules/"+created.Rule.ID, createdRuleResponse{ruleResponse: toRuleResponse(created.Rule), Secret: created.Secret})
}

func (h *RuleHandler) ListRules(writer http.ResponseWriter, request *http.Request) {
	cursor, limit, err := parsePage(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	rulePage, err := h.rules.ListRules(request.Context(), readActor(request.Context()), rulebook.PageInput{Cursor: cursor, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[ruleResponse]{Items: convertItems(rulePage.Rules, toRuleResponse), NextCursor: rulePage.NextCursor})
}

func (h *RuleHandler) FindRule(writer http.ResponseWriter, request *http.Request) {
	output, err := h.rules.FindRule(request.Context(), readActor(request.Context()), request.PathValue("id"))
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toRuleResponse(output))
}

func (h *RuleHandler) UpdateRule(writer http.ResponseWriter, request *http.Request) {
	var body updateRuleRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	input := rulebook.UpdateRuleInput{ID: request.PathValue("id"), Destination: body.Destination, IsEnabled: body.IsEnabled}
	if body.Filters != nil {
		filters := body.Filters.toFilters()
		input.Filters = &filters
	}
	output, err := h.rules.UpdateRule(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toRuleResponse(output))
}

func (h *RuleHandler) DeleteRule(writer http.ResponseWriter, request *http.Request) {
	if err := h.rules.DeleteRule(request.Context(), readActor(request.Context()), request.PathValue("id")); err != nil {
		writeError(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}
