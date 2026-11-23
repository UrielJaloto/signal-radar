package catalog

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

type CreateWatchInput struct {
	Name      string
	Query     string
	Sources   []string
	Languages []string
	IsEnabled bool
}

type UpdateWatchInput struct {
	ID        string
	Name      *string
	Query     *string
	Sources   *[]string
	Languages *[]string
	IsEnabled *bool
}

type PageInput struct {
	Cursor string
	Limit  int
}

type WatchOutput struct {
	ID        string
	Name      string
	Query     string
	Sources   []string
	Languages []string
	IsEnabled bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

type WatchPage struct {
	Watches    []WatchOutput
	NextCursor string
}

type WatchChange struct {
	TenantID  string
	WatchID   string
	IsDeleted bool
	Watch     WatchOutput
}

func toWatchOutput(source watch.Watch) WatchOutput {
	return WatchOutput{
		ID: source.ID(), Name: source.Name(), Query: source.Query().Text(), Sources: source.Sources(),
		Languages: source.Languages(), IsEnabled: source.IsEnabled(), CreatedAt: source.CreatedAt(), UpdatedAt: source.UpdatedAt(),
	}
}

func toWatchPage(watches []watch.Watch, next page.Cursor) WatchPage {
	outputs := make([]WatchOutput, 0, len(watches))
	for _, listed := range watches {
		outputs = append(outputs, toWatchOutput(listed))
	}
	return WatchPage{Watches: outputs, NextCursor: page.EncodeNext(next)}
}
