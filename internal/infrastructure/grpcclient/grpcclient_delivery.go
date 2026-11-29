package grpcclient

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	deliveryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/delivery/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

var deliveryStatusesFromWire = map[deliveryv1.DeliveryStatus]string{
	deliveryv1.DeliveryStatus_DELIVERY_STATUS_PENDING:   alert.DeliveryPending,
	deliveryv1.DeliveryStatus_DELIVERY_STATUS_SENDING:   alert.DeliverySending,
	deliveryv1.DeliveryStatus_DELIVERY_STATUS_SUCCEEDED: alert.DeliverySucceeded,
	deliveryv1.DeliveryStatus_DELIVERY_STATUS_DEAD:      alert.DeliveryDead,
}

type DeliveryClient struct {
	client deliveryv1.DeliveryServiceClient
	caller caller
}

func NewDeliveryClient(connection grpc.ClientConnInterface, settings ClientSettings) DeliveryClient {
	return DeliveryClient{client: deliveryv1.NewDeliveryServiceClient(connection), caller: caller{service: "delivery service", timeout: settings.CallTimeout}}
}

func (c DeliveryClient) ListDeliveries(ctx context.Context, request insight.DeliveryRequest) (insight.DeliveryPage, error) {
	ctx, cancel := c.caller.applyDeadline(ctx)
	defer cancel()
	response, err := c.client.ListDeliveries(ctx, &deliveryv1.ListDeliveriesRequest{
		TenantId: request.TenantID, RuleId: request.RuleID, Cursor: request.Cursor.EncodeNext(), Limit: int32(request.Limit),
	})
	if err != nil {
		return insight.DeliveryPage{}, c.caller.translateError(err, insight.ErrRuleNotFound)
	}
	nextCursor, err := page.ParseCursor(response.GetNextCursor())
	if err != nil {
		return insight.DeliveryPage{}, fmt.Errorf("reading delivery cursor: %w", err)
	}
	deliveries := make([]insight.DeliveryView, 0, len(response.GetDeliveries()))
	for _, wire := range response.GetDeliveries() {
		deliveries = append(deliveries, toDeliveryView(wire))
	}
	return insight.DeliveryPage{Deliveries: deliveries, NextCursor: nextCursor}, nil
}

func toDeliveryView(wire *deliveryv1.Delivery) insight.DeliveryView {
	view := insight.DeliveryView{
		ID: wire.GetId(), Status: deliveryStatusesFromWire[wire.GetStatus()], Attempts: int(wire.GetAttempts()),
		LastError: wire.GetLastError(), CreatedAt: decodeTimestamp(wire.GetCreatedAt()),
	}
	if wire.GetStatus() == deliveryv1.DeliveryStatus_DELIVERY_STATUS_SUCCEEDED {
		view.DeliveredAt = decodeTimestamp(wire.GetLastAttemptAt())
	}
	return view
}
