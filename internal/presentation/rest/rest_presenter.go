package rest

import (
	"encoding/json"
	"net/http"
	"time"
)

type listResponse[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor"`
}

func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}

func writeCreated(writer http.ResponseWriter, location string, body any) {
	writer.Header().Set("Location", location)
	writeJSON(writer, http.StatusCreated, body)
}

func formatOptionalTime(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	return &value
}

func convertItems[S any, T any](sources []S, convert func(S) T) []T {
	items := make([]T, 0, len(sources))
	for _, source := range sources {
		items = append(items, convert(source))
	}
	return items
}
