package rest

import (
	"context"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

type AuditReader interface {
	ListAudit(ctx context.Context, requester actor.Actor, input access.PageInput) (access.AuditPage, error)
}

type AuditHandler struct {
	audit AuditReader
}

func NewAuditHandler(audit AuditReader) *AuditHandler {
	return &AuditHandler{audit: audit}
}

func (h *AuditHandler) ListAudit(writer http.ResponseWriter, request *http.Request) {
	cursor, limit, err := parsePage(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	auditPage, err := h.audit.ListAudit(request.Context(), readActor(request.Context()), access.PageInput{Cursor: cursor, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[auditResponse]{Items: convertItems(auditPage.Entries, toAuditResponse), NextCursor: auditPage.NextCursor})
}
