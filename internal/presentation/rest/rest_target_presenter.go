package rest

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
)

type targetResponse struct {
	Format              string     `json:"format"`
	Reference           string     `json:"reference"`
	Origin              string     `json:"origin"`
	State               string     `json:"state"`
	ChangedAt           *time.Time `json:"changed_at"`
	LastSuccessAt       *time.Time `json:"last_success_at"`
	LastFailureAt       *time.Time `json:"last_failure_at"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	Items               int        `json:"items"`
}

func toTargetResponse(known target.Target) targetResponse {
	snapshot := known.Snapshot()
	return targetResponse{
		Format: snapshot.Format, Reference: snapshot.Reference, Origin: snapshot.Origin, State: snapshot.State,
		ChangedAt: formatOptionalTime(snapshot.ChangedAt), LastSuccessAt: formatOptionalTime(snapshot.Health.LastSuccessAt),
		LastFailureAt: formatOptionalTime(snapshot.Health.LastFailureAt), ConsecutiveFailures: snapshot.Health.ConsecutiveFailures,
		Items: snapshot.Health.Items,
	}
}
