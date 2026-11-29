package grpcapi

import (
	"context"

	deliveryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/delivery/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/deliverylog"
)

var deliveryStatusesToWire = map[string]deliveryv1.DeliveryStatus{
	alert.DeliveryPending:   deliveryv1.DeliveryStatus_DELIVERY_STATUS_PENDING,
	alert.DeliverySending:   deliveryv1.DeliveryStatus_DELIVERY_STATUS_SENDING,
	alert.DeliverySucceeded: deliveryv1.DeliveryStatus_DELIVERY_STATUS_SUCCEEDED,
	alert.DeliveryDead:      deliveryv1.DeliveryStatus_DELIVERY_STATUS_DEAD,
}

type DeliveryLister interface {
	ListDeliveries(ctx context.Context, input deliverylog.ListInput) (deliverylog.DeliveryPage, error)
}

type DeliveryServer struct {
	deliveryv1.UnimplementedDeliveryServiceServer
	deliveries DeliveryLister
}

func NewDeliveryServer(deliveries DeliveryLister) *DeliveryServer {
	return &DeliveryServer{deliveries: deliveries}
}

func (s *DeliveryServer) ListDeliveries(ctx context.Context, request *deliveryv1.ListDeliveriesRequest) (*deliveryv1.ListDeliveriesResponse, error) {
	input := deliverylog.ListInput{TenantID: request.GetTenantId(), RuleID: request.GetRuleId(), Cursor: request.GetCursor(), Limit: int(request.GetLimit())}
	deliveries, err := s.deliveries.ListDeliveries(ctx, input)
	if err != nil {
		return nil, toStatus(err)
	}
	return toDeliveriesResponse(deliveries), nil
}

func toDeliveriesResponse(deliveries deliverylog.DeliveryPage) *deliveryv1.ListDeliveriesResponse {
	wire := make([]*deliveryv1.Delivery, 0, len(deliveries.Deliveries))
	for _, view := range deliveries.Deliveries {
		wire = append(wire, &deliveryv1.Delivery{
			Id: view.ID, Status: deliveryStatusesToWire[view.Status], Attempts: int32(view.Attempts), LastError: view.LastError,
			CreatedAt: encodeTimestamp(view.CreatedAt), LastAttemptAt: encodeTimestamp(view.LastAttemptAt), NextAttemptAt: encodeTimestamp(view.NextAttemptAt),
		})
	}
	return &deliveryv1.ListDeliveriesResponse{Deliveries: wire, NextCursor: deliveries.NextCursor}
}
