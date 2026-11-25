package trending

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
)

type BucketQuery struct {
	TenantID string
	WatchID  string
	From     time.Time
	To       time.Time
}

type ActiveWatch struct {
	TenantID string
	WatchID  string
}

type SeriesInput struct {
	TenantID string
	WatchID  string
	Window   string
}

type SeriesPoint struct {
	Start time.Time
	Count int64
}

type Spike struct {
	TenantID        string
	WatchID         string
	Hour            time.Time
	RecentCount     int64
	BaselineAverage float64
	DetectedAt      time.Time
}

func toSeriesPoints(points []trend.Point) []SeriesPoint {
	outputs := make([]SeriesPoint, 0, len(points))
	for _, point := range points {
		outputs = append(outputs, SeriesPoint{Start: point.Start, Count: point.Count})
	}
	return outputs
}

func toSpike(tenantID string, hour time.Time, detected trend.Spike) Spike {
	return Spike{
		TenantID: tenantID, WatchID: detected.WatchID, Hour: hour, RecentCount: detected.RecentCount,
		BaselineAverage: detected.BaselineAverage, DetectedAt: detected.DetectedAt,
	}
}
