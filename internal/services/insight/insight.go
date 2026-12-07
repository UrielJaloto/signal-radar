package insight

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

const maximumPeriod = 90 * 24 * time.Hour

var (
	ErrForbidden      = errors.New("forbidden")
	ErrInvalidPeriod  = errors.New("invalid period")
	ErrMissingWatch   = errors.New("missing watch")
	ErrWatchNotFound  = errors.New("watch not found")
	ErrRuleNotFound   = errors.New("alert rule not found")
	ErrSignalNotFound = errors.New("signal not found")
	ErrInvalidStatus  = signal.ErrInvalidStatus
)

type SignalSearcher interface {
	SearchSignals(ctx context.Context, request SearchRequest) (SearchResult, error)
	SummarizeSignals(ctx context.Context, request SummaryRequest) (SummaryResult, error)
	ChangeSignalStatus(ctx context.Context, request StatusRequest) error
}

type TrendReader interface {
	ReadTrend(ctx context.Context, request TrendRequest) ([]trend.Point, error)
}

type DeliveryReader interface {
	ListDeliveries(ctx context.Context, request DeliveryRequest) (DeliveryPage, error)
}

type WatchFinder interface {
	FindWatch(ctx context.Context, tenantID, id string) (watch.Watch, bool, error)
}

type RuleFinder interface {
	FindRule(ctx context.Context, tenantID, id string) (alert.Rule, bool, error)
}

type Service struct {
	signals    SignalSearcher
	trends     TrendReader
	deliveries DeliveryReader
	watches    WatchFinder
	rules      RuleFinder
}

func NewService(signals SignalSearcher, trends TrendReader, deliveries DeliveryReader, watches WatchFinder, rules RuleFinder) *Service {
	return &Service{signals: signals, trends: trends, deliveries: deliveries, watches: watches, rules: rules}
}

func (s *Service) Search(ctx context.Context, requester actor.Actor, input SearchInput) (SearchPage, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadSignals); err != nil {
		return SearchPage{}, err
	}
	request, err := buildSearchRequest(requester.TenantID(), input)
	if err != nil {
		return SearchPage{}, err
	}
	result, err := s.signals.SearchSignals(ctx, request)
	if err != nil {
		return SearchPage{}, fmt.Errorf("searching signals: %w", err)
	}
	return SearchPage{Signals: result.Signals, NextCursor: result.NextCursor.EncodeNext()}, nil
}

func buildSearchRequest(tenantID string, input SearchInput) (SearchRequest, error) {
	query, err := parseOptionalQuery(input.Query)
	if err != nil {
		return SearchRequest{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return SearchRequest{}, err
	}
	if err := validatePeriod(input.From, input.To); err != nil {
		return SearchRequest{}, err
	}
	return SearchRequest{
		TenantID: tenantID, Query: query, Filters: input.Filters, From: input.From, To: input.To, Cursor: cursor, Limit: limit,
	}, nil
}

func parseOptionalQuery(text string) (watch.Query, error) {
	if text == "" {
		return watch.Query{}, nil
	}
	return watch.ParseQuery(text)
}

func (s *Service) ChangeStatus(ctx context.Context, requester actor.Actor, input StatusInput) error {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteWatches); err != nil {
		return err
	}
	if err := signal.ValidateTriageStatus(input.Status); err != nil {
		return err
	}
	request := StatusRequest{TenantID: requester.TenantID(), Fingerprint: input.Fingerprint, Status: input.Status}
	if err := s.signals.ChangeSignalStatus(ctx, request); err != nil {
		return fmt.Errorf("changing signal status: %w", err)
	}
	return nil
}

func (s *Service) Summarize(ctx context.Context, requester actor.Actor, input SummaryInput) (SummaryResult, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadSignals); err != nil {
		return SummaryResult{}, err
	}
	if err := validatePeriod(input.From, input.To); err != nil {
		return SummaryResult{}, err
	}
	if input.WatchID == "" {
		return SummaryResult{}, ErrMissingWatch
	}
	if err := s.validateWatch(ctx, requester.TenantID(), input.WatchID); err != nil {
		return SummaryResult{}, err
	}
	request := SummaryRequest{TenantID: requester.TenantID(), WatchID: input.WatchID, From: input.From, To: input.To}
	result, err := s.signals.SummarizeSignals(ctx, request)
	if err != nil {
		return SummaryResult{}, fmt.Errorf("summarizing signals: %w", err)
	}
	return result, nil
}

func (s *Service) ReadTrend(ctx context.Context, requester actor.Actor, input TrendInput) ([]PointOutput, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadWatches); err != nil {
		return nil, err
	}
	if _, err := trend.ResolveBucketLayout(input.Window); err != nil {
		return nil, err
	}
	if err := s.validateWatch(ctx, requester.TenantID(), input.WatchID); err != nil {
		return nil, err
	}
	points, err := s.trends.ReadTrend(ctx, TrendRequest{TenantID: requester.TenantID(), WatchID: input.WatchID, Window: input.Window})
	if err != nil {
		return nil, fmt.Errorf("reading trend: %w", err)
	}
	return toPointOutputs(points), nil
}

func (s *Service) ListDeliveries(ctx context.Context, requester actor.Actor, input DeliveryListInput) (DeliveryListPage, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadAlerts); err != nil {
		return DeliveryListPage{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return DeliveryListPage{}, err
	}
	if err := s.validateRule(ctx, requester.TenantID(), input.RuleID); err != nil {
		return DeliveryListPage{}, err
	}
	request := DeliveryRequest{TenantID: requester.TenantID(), RuleID: input.RuleID, Cursor: cursor, Limit: limit}
	listed, err := s.deliveries.ListDeliveries(ctx, request)
	if err != nil {
		return DeliveryListPage{}, fmt.Errorf("listing deliveries: %w", err)
	}
	return DeliveryListPage{Deliveries: listed.Deliveries, NextCursor: listed.NextCursor.EncodeNext()}, nil
}

func (s *Service) validateWatch(ctx context.Context, tenantID, watchID string) error {
	_, isFound, err := s.watches.FindWatch(ctx, tenantID, watchID)
	if err != nil {
		return fmt.Errorf("finding watch: %w", err)
	}
	if !isFound {
		return ErrWatchNotFound
	}
	return nil
}

func (s *Service) validateRule(ctx context.Context, tenantID, ruleID string) error {
	_, isFound, err := s.rules.FindRule(ctx, tenantID, ruleID)
	if err != nil {
		return fmt.Errorf("finding alert rule: %w", err)
	}
	if !isFound {
		return ErrRuleNotFound
	}
	return nil
}

func validatePeriod(from, to time.Time) error {
	if from.IsZero() || to.IsZero() {
		return nil
	}
	if !from.Before(to) || to.Sub(from) > maximumPeriod {
		return ErrInvalidPeriod
	}
	return nil
}

func authorizeRequester(ctx context.Context, requester actor.Actor, permission string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !requester.IsAllowed(permission) {
		return ErrForbidden
	}
	return nil
}
