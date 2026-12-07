package rest

import (
	"context"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
)

type TargetRegistry interface {
	ListTargets(ctx context.Context, requester actor.Actor, filter discovery.TargetFilter) ([]target.Target, error)
	CreateTarget(ctx context.Context, requester actor.Actor, input discovery.TargetInput) (target.Target, error)
	ChangeTargetState(ctx context.Context, requester actor.Actor, input discovery.StateInput) (target.Target, error)
}

type TargetHandler struct {
	targets TargetRegistry
}

func NewTargetHandler(targets TargetRegistry) *TargetHandler {
	return &TargetHandler{targets: targets}
}

type createTargetRequest struct {
	Format    string `json:"format"`
	Reference string `json:"reference"`
}

type changeTargetStateRequest struct {
	State string `json:"state"`
}

func (h *TargetHandler) ListTargets(writer http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	listed, err := h.targets.ListTargets(request.Context(), readActor(request.Context()), discovery.TargetFilter{State: query.Get("state"), Origin: query.Get("origin")})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[targetResponse]{Items: convertItems(listed, toTargetResponse)})
}

func (h *TargetHandler) CreateTarget(writer http.ResponseWriter, request *http.Request) {
	var body createTargetRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	created, err := h.targets.CreateTarget(request.Context(), readActor(request.Context()), discovery.TargetInput{Format: body.Format, Reference: body.Reference})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeCreated(writer, "/v1/targets/"+created.Format()+"/"+created.Reference(), toTargetResponse(created))
}

func (h *TargetHandler) ChangeTargetState(writer http.ResponseWriter, request *http.Request) {
	var body changeTargetStateRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	input := discovery.StateInput{Format: request.PathValue("format"), Reference: request.PathValue("reference"), State: body.State}
	changed, err := h.targets.ChangeTargetState(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toTargetResponse(changed))
}
