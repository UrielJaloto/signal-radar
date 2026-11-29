package grpcapi

import (
	"context"

	trendv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/trend/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

var windowsFromWire = map[trendv1.Window]string{
	trendv1.Window_WINDOW_HOUR:      trend.WindowHour,
	trendv1.Window_WINDOW_SIX_HOURS: trend.WindowSixHours,
	trendv1.Window_WINDOW_DAY:       trend.WindowDay,
}

type SeriesReader interface {
	ReadSeries(ctx context.Context, input trending.SeriesInput) ([]trending.SeriesPoint, error)
}

type TrendServer struct {
	trendv1.UnimplementedTrendServiceServer
	series SeriesReader
}

func NewTrendServer(series SeriesReader) *TrendServer {
	return &TrendServer{series: series}
}

func (s *TrendServer) ReadSeries(ctx context.Context, request *trendv1.ReadSeriesRequest) (*trendv1.ReadSeriesResponse, error) {
	input := trending.SeriesInput{TenantID: request.GetTenantId(), WatchID: request.GetWatchId(), Window: windowsFromWire[request.GetWindow()]}
	points, err := s.series.ReadSeries(ctx, input)
	if err != nil {
		return nil, toStatus(err)
	}
	return toSeriesResponse(points), nil
}

func toSeriesResponse(points []trending.SeriesPoint) *trendv1.ReadSeriesResponse {
	wire := make([]*trendv1.Point, 0, len(points))
	for _, point := range points {
		wire = append(wire, &trendv1.Point{Start: encodeTimestamp(point.Start), Count: point.Count})
	}
	return &trendv1.ReadSeriesResponse{Points: wire}
}
