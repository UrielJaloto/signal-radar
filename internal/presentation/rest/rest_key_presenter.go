package rest

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/access"
)

type keyResponse struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Scopes     []string   `json:"scopes"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
}

type issuedKeyResponse struct {
	keyResponse
	Token string `json:"token"`
}

func toKeyResponse(output access.KeyOutput) keyResponse {
	return keyResponse{
		ID: output.ID, Name: output.Name, Scopes: nonNilStrings(output.Scopes), CreatedAt: output.CreatedAt,
		LastUsedAt: formatOptionalTime(output.LastUsedAt), RevokedAt: formatOptionalTime(output.RevokedAt),
	}
}
