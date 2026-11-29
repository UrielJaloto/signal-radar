package rest

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

type auditResponse struct {
	ID            string    `json:"id"`
	ActorID       string    `json:"actor_id"`
	Action        string    `json:"action"`
	ResourceID    string    `json:"resource_id"`
	RequestID     string    `json:"request_id"`
	ClientAddress string    `json:"client_address,omitempty"`
	OccurredAt    time.Time `json:"occurred_at"`
}

func toAuditResponse(output access.AuditOutput) auditResponse {
	return auditResponse{
		ID: output.ID, ActorID: output.ActorID, Action: output.Action, ResourceID: output.ResourceID, RequestID: output.RequestID,
		ClientAddress: output.ClientAddress, OccurredAt: output.OccurredAt,
	}
}
