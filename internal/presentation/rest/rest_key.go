package rest

import (
	"context"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

type KeyIssuer interface {
	IssueKey(ctx context.Context, requester actor.Actor, input access.IssueKeyInput) (access.IssuedKey, error)
	RevokeKey(ctx context.Context, requester actor.Actor, keyID string) error
	ListKeys(ctx context.Context, requester actor.Actor, input access.PageInput) (access.KeyPage, error)
}

type KeyHandler struct {
	keys KeyIssuer
}

func NewKeyHandler(keys KeyIssuer) *KeyHandler {
	return &KeyHandler{keys: keys}
}

type issueKeyRequest struct {
	Name   string   `json:"name"`
	Scopes []string `json:"scopes"`
}

func (h *KeyHandler) IssueKey(writer http.ResponseWriter, request *http.Request) {
	var body issueKeyRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	issued, err := h.keys.IssueKey(request.Context(), readActor(request.Context()), access.IssueKeyInput{Name: body.Name, Scopes: body.Scopes})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeCreated(writer, "/v1/api-keys/"+issued.Key.ID, issuedKeyResponse{keyResponse: toKeyResponse(issued.Key), Token: issued.Token})
}

func (h *KeyHandler) ListKeys(writer http.ResponseWriter, request *http.Request) {
	cursor, limit, err := parsePage(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	keyPage, err := h.keys.ListKeys(request.Context(), readActor(request.Context()), access.PageInput{Cursor: cursor, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[keyResponse]{Items: convertItems(keyPage.Keys, toKeyResponse), NextCursor: keyPage.NextCursor})
}

func (h *KeyHandler) RevokeKey(writer http.ResponseWriter, request *http.Request) {
	if err := h.keys.RevokeKey(request.Context(), readActor(request.Context()), request.PathValue("id")); err != nil {
		writeError(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}
