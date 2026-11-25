package deliverylog

import (
	"context"
	"errors"
	"fmt"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

var (
	ErrMissingTenant = errors.New("missing tenant")
	ErrMissingRule   = errors.New("missing alert rule")
)

type DeliveryLister interface {
	ListDeliveries(ctx context.Context, query DeliveryQuery) ([]DeliveryView, error)
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
}

type Service struct {
	deliveries  DeliveryLister
	transaction Transaction
}

func NewService(deliveries DeliveryLister, transaction Transaction) *Service {
	return &Service{deliveries: deliveries, transaction: transaction}
}

func (s *Service) ListDeliveries(ctx context.Context, input ListInput) (DeliveryPage, error) {
	query, err := buildDeliveryQuery(ctx, input)
	if err != nil {
		return DeliveryPage{}, err
	}
	var listed []DeliveryView
	err = s.transaction.Run(ctx, input.TenantID, func(ctx context.Context) error {
		var listError error
		listed, listError = s.deliveries.ListDeliveries(ctx, query)
		return listError
	})
	if err != nil {
		return DeliveryPage{}, fmt.Errorf("listing deliveries: %w", err)
	}
	return buildDeliveryPage(listed, query.Limit)
}

func buildDeliveryQuery(ctx context.Context, input ListInput) (DeliveryQuery, error) {
	if err := ctx.Err(); err != nil {
		return DeliveryQuery{}, err
	}
	if input.TenantID == "" {
		return DeliveryQuery{}, ErrMissingTenant
	}
	if input.RuleID == "" {
		return DeliveryQuery{}, ErrMissingRule
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return DeliveryQuery{}, err
	}
	return DeliveryQuery{TenantID: input.TenantID, RuleID: input.RuleID, Cursor: cursor, Limit: limit}, nil
}

func buildDeliveryPage(listed []DeliveryView, limit page.Limit) (DeliveryPage, error) {
	if len(listed) < int(limit) {
		return DeliveryPage{Deliveries: listed}, nil
	}
	last := listed[len(listed)-1]
	next, err := page.NewCursor(last.CreatedAt, last.ID)
	if err != nil {
		return DeliveryPage{}, fmt.Errorf("building next cursor: %w", err)
	}
	return DeliveryPage{Deliveries: listed, NextCursor: next.Encode()}, nil
}
