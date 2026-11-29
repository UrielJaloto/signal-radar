package rest

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
)

type watchResponse struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Query     string    `json:"query"`
	Sources   []string  `json:"sources"`
	Languages []string  `json:"languages"`
	IsEnabled bool      `json:"is_enabled"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func toWatchResponse(output catalog.WatchOutput) watchResponse {
	return watchResponse{
		ID: output.ID, Name: output.Name, Query: output.Query, Sources: nonNilStrings(output.Sources), Languages: nonNilStrings(output.Languages),
		IsEnabled: output.IsEnabled, CreatedAt: output.CreatedAt, UpdatedAt: output.UpdatedAt,
	}
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
