package insight

import (
	"context"
	"fmt"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

const MaximumExportSignals = 10_000

func (s *Service) Export(ctx context.Context, requester actor.Actor, input ExportInput) (ExportResult, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadSignals); err != nil {
		return ExportResult{}, err
	}
	if input.WatchID == "" {
		return ExportResult{}, ErrMissingWatch
	}
	cursor, err := parseExportCursor(input.Since)
	if err != nil {
		return ExportResult{}, err
	}
	if err := s.validateWatch(ctx, requester.TenantID(), input.WatchID); err != nil {
		return ExportResult{}, err
	}
	request := SearchRequest{
		TenantID: requester.TenantID(), Filters: SignalFilters{WatchID: input.WatchID, Status: signal.StatusNew},
		Cursor: cursor, Limit: page.MaximumLimit, IsAscending: true,
	}
	return s.collectExport(ctx, request)
}

func parseExportCursor(encoded string) (page.Cursor, error) {
	if encoded == "" {
		return page.Cursor{}, nil
	}
	return page.ParseCursor(encoded)
}

func (s *Service) collectExport(ctx context.Context, request SearchRequest) (ExportResult, error) {
	exported := []SignalView{}
	for len(exported) < MaximumExportSignals {
		result, err := s.signals.SearchSignals(ctx, request)
		if err != nil {
			return ExportResult{}, fmt.Errorf("exporting signals: %w", err)
		}
		exported = append(exported, result.Signals...)
		if len(result.Signals) < int(request.Limit) {
			break
		}
		last := result.Signals[len(result.Signals)-1]
		if request.Cursor, err = page.NewCursor(last.PublishedAt, last.ID); err != nil {
			return ExportResult{}, fmt.Errorf("building export cursor: %w", err)
		}
	}
	return ExportResult{Signals: exported, NextCursor: buildExportCursor(exported, request.Cursor)}, nil
}

func buildExportCursor(exported []SignalView, since page.Cursor) string {
	if len(exported) == 0 {
		return since.EncodeNext()
	}
	last := exported[len(exported)-1]
	next, err := page.NewCursor(last.PublishedAt, last.ID)
	if err != nil {
		return since.EncodeNext()
	}
	return next.Encode()
}
