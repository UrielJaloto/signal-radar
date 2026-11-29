package grpcclient

import (
	"context"

	"google.golang.org/grpc"

	trendv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/trend/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

var windowsToWire = map[string]trendv1.Window{
	trend.WindowHour:     trendv1.Window_WINDOW_HOUR,
	trend.WindowSixHours: trendv1.Window_WINDOW_SIX_HOURS,
	trend.WindowDay:      trendv1.Window_WINDOW_DAY,
}

type TrendClient struct {
	client trendv1.TrendServiceClient
	caller caller
}

func NewTrendClient(connection grpc.ClientConnInterface, settings ClientSettings) TrendClient {
	return TrendClient{client: trendv1.NewTrendServiceClient(connection), caller: caller{service: "trend service", timeout: settings.CallTimeout}}
}

func (c TrendClient) ReadTrend(ctx context.Context, request insight.TrendRequest) ([]trend.Point, error) {
	ctx, cancel := c.caller.applyDeadline(ctx)
	defer cancel()
	response, err := c.client.ReadSeries(ctx, &trendv1.ReadSeriesRequest{
		TenantId: request.TenantID, WatchId: request.WatchID, Window: windowsToWire[request.Window],
	})
	if err != nil {
		return nil, c.caller.translateError(err, insight.ErrWatchNotFound)
	}
	points := make([]trend.Point, 0, len(response.GetPoints()))
	for _, wire := range response.GetPoints() {
		points = append(points, trend.Point{Start: decodeTimestamp(wire.GetStart()), Count: wire.GetCount()})
	}
	return points, nil
}
