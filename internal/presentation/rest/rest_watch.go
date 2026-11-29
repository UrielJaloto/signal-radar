package rest

import (
	"context"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
)

type WatchCatalog interface {
	CreateWatch(ctx context.Context, requester actor.Actor, input catalog.CreateWatchInput) (catalog.WatchOutput, error)
	UpdateWatch(ctx context.Context, requester actor.Actor, input catalog.UpdateWatchInput) (catalog.WatchOutput, error)
	DeleteWatch(ctx context.Context, requester actor.Actor, watchID string) error
	FindWatch(ctx context.Context, requester actor.Actor, watchID string) (catalog.WatchOutput, error)
	ListWatches(ctx context.Context, requester actor.Actor, input catalog.PageInput) (catalog.WatchPage, error)
}

type WatchHandler struct {
	watches WatchCatalog
}

func NewWatchHandler(watches WatchCatalog) *WatchHandler {
	return &WatchHandler{watches: watches}
}

type createWatchRequest struct {
	Name      string   `json:"name"`
	Query     string   `json:"query"`
	Sources   []string `json:"sources"`
	Languages []string `json:"languages"`
	IsEnabled *bool    `json:"is_enabled"`
}

type updateWatchRequest struct {
	Name      *string   `json:"name"`
	Query     *string   `json:"query"`
	Sources   *[]string `json:"sources"`
	Languages *[]string `json:"languages"`
	IsEnabled *bool     `json:"is_enabled"`
}

func (h *WatchHandler) CreateWatch(writer http.ResponseWriter, request *http.Request) {
	var body createWatchRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	isEnabled := body.IsEnabled == nil || *body.IsEnabled
	input := catalog.CreateWatchInput{Name: body.Name, Query: body.Query, Sources: body.Sources, Languages: body.Languages, IsEnabled: isEnabled}
	output, err := h.watches.CreateWatch(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeCreated(writer, "/v1/watches/"+output.ID, toWatchResponse(output))
}

func (h *WatchHandler) ListWatches(writer http.ResponseWriter, request *http.Request) {
	cursor, limit, err := parsePage(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	watchPage, err := h.watches.ListWatches(request.Context(), readActor(request.Context()), catalog.PageInput{Cursor: cursor, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[watchResponse]{Items: convertItems(watchPage.Watches, toWatchResponse), NextCursor: watchPage.NextCursor})
}

func (h *WatchHandler) FindWatch(writer http.ResponseWriter, request *http.Request) {
	output, err := h.watches.FindWatch(request.Context(), readActor(request.Context()), request.PathValue("id"))
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toWatchResponse(output))
}

func (h *WatchHandler) UpdateWatch(writer http.ResponseWriter, request *http.Request) {
	var body updateWatchRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	input := catalog.UpdateWatchInput{
		ID: request.PathValue("id"), Name: body.Name, Query: body.Query, Sources: body.Sources, Languages: body.Languages, IsEnabled: body.IsEnabled,
	}
	output, err := h.watches.UpdateWatch(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toWatchResponse(output))
}

func (h *WatchHandler) DeleteWatch(writer http.ResponseWriter, request *http.Request) {
	if err := h.watches.DeleteWatch(request.Context(), readActor(request.Context()), request.PathValue("id")); err != nil {
		writeError(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}
