package trend

import (
	"errors"
	"time"
)

const (
	WindowHour     = "1h"
	WindowSixHours = "6h"
	WindowDay      = "24h"
)

const (
	recentMinutes       = 10
	baselineWindows     = 36
	minimumSpikeCount   = 20
	spikeBaselineFactor = 3
)

var ErrInvalidWindow = errors.New("invalid trend window")

type BucketLayout struct {
	width time.Duration
	count int
}

var bucketLayouts = map[string]BucketLayout{
	WindowHour:     {width: time.Minute, count: 60},
	WindowSixHours: {width: 5 * time.Minute, count: 72},
	WindowDay:      {width: 15 * time.Minute, count: 96},
}

type Point struct {
	Start time.Time
	Count int64
}

type Increment struct {
	TenantID    string
	WatchID     string
	Fingerprint string
	Minute      time.Time
}

type Spike struct {
	WatchID         string
	RecentCount     int64
	BaselineAverage float64
	DetectedAt      time.Time
}

func ResolveBucketLayout(window string) (BucketLayout, error) {
	layout, isKnown := bucketLayouts[window]
	if !isKnown {
		return BucketLayout{}, ErrInvalidWindow
	}
	return layout, nil
}

func (l BucketLayout) Span() time.Duration {
	return l.width * time.Duration(l.count)
}

func (l BucketLayout) BuildSeries(minuteCounts map[time.Time]int64, now time.Time) []Point {
	end := now.Truncate(time.Minute).Add(time.Minute)
	start := end.Add(-l.Span())
	points := make([]Point, l.count)
	for index := range points {
		points[index].Start = start.Add(l.width * time.Duration(index))
	}
	for minute, minuteCount := range minuteCounts {
		if index := findBucketIndex(minute.Truncate(time.Minute), start, l.width); index >= 0 && index < l.count {
			points[index].Count += minuteCount
		}
	}
	return points
}

func findBucketIndex(minute, start time.Time, width time.Duration) int {
	if minute.Before(start) {
		return -1
	}
	return int(minute.Sub(start) / width)
}

func DetectSpike(watchID string, minuteCounts map[time.Time]int64, now time.Time) (Spike, bool) {
	end := now.Truncate(time.Minute).Add(time.Minute)
	recentStart := end.Add(-recentMinutes * time.Minute)
	baselineStart := recentStart.Add(-baselineWindows * recentMinutes * time.Minute)
	recent := sumMinutes(minuteCounts, recentStart, end)
	average := float64(sumMinutes(minuteCounts, baselineStart, recentStart)) / baselineWindows
	if !isSpike(recent, average) {
		return Spike{}, false
	}
	return Spike{WatchID: watchID, RecentCount: recent, BaselineAverage: average, DetectedAt: now}, true
}

func sumMinutes(minuteCounts map[time.Time]int64, start, end time.Time) int64 {
	var total int64
	for minute, minuteCount := range minuteCounts {
		truncated := minute.Truncate(time.Minute)
		if !truncated.Before(start) && truncated.Before(end) {
			total += minuteCount
		}
	}
	return total
}

func isSpike(recent int64, baselineAverage float64) bool {
	return recent >= minimumSpikeCount && float64(recent) >= spikeBaselineFactor*baselineAverage
}
