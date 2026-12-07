package source

import (
	"context"
	"fmt"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

func (c *DocumentConnector) emitWithdrawals(ctx context.Context, result documentResult, emit func(context.Context, []ingestion.SourceItem) error) error {
	if !result.isFresh {
		return nil
	}
	targetKey := c.format.name + ":" + result.reference
	older, newer, err := c.history.ReadSnapshots(ctx, targetKey)
	if err != nil {
		return &PollError{Source: c.format.name, Cause: fmt.Errorf("reading document history: %w", err)}
	}
	current := collectExternalIDs(result.items)
	withdrawnAt := c.clock.Now().UTC()
	for _, externalID := range older {
		if slices.Contains(newer, externalID) || slices.Contains(current, externalID) {
			continue
		}
		withdrawal := ingestion.SourceItem{ExternalID: externalID, PublishedAt: withdrawnAt, IsWithdrawal: true}
		if err := c.emitter.EmitItem(ctx, emit, withdrawal); err != nil {
			return err
		}
	}
	if err := c.history.WriteSnapshots(ctx, targetKey, newer, current); err != nil {
		return &PollError{Source: c.format.name, Cause: fmt.Errorf("writing document history: %w", err)}
	}
	return nil
}

func collectExternalIDs(items []ingestion.SourceItem) []string {
	externalIDs := make([]string, len(items))
	for index, item := range items {
		externalIDs[index] = item.ExternalID
	}
	return externalIDs
}
