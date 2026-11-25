package trend

import (
	"errors"
	"testing"
	"time"
)

var now = time.Date(2026, 1, 2, 3, 4, 30, 0, time.UTC)

func minutesAgo(minutes int) time.Time {
	return now.Truncate(time.Minute).Add(-time.Duration(minutes) * time.Minute)
}

func TestResolveBucketLayout_Cases(t *testing.T) {
	cases := []struct {
		window string
		width  time.Duration
		count  int
		err    error
	}{
		{window: WindowHour, width: time.Minute, count: 60},
		{window: WindowSixHours, width: 5 * time.Minute, count: 72},
		{window: WindowDay, width: 15 * time.Minute, count: 96},
		{window: "2h", err: ErrInvalidWindow},
	}
	for _, testCase := range cases {
		t.Run(testCase.window, func(t *testing.T) {
			layout, err := ResolveBucketLayout(testCase.window)
			if !errors.Is(err, testCase.err) || layout.width != testCase.width || layout.count != testCase.count || layout.Span() != testCase.width*time.Duration(testCase.count) {
				t.Fatalf("layout = %v %d %v, want %v %d %v", layout.width, layout.count, err, testCase.width, testCase.count, testCase.err)
			}
		})
	}
}

func TestBucketLayout_BuildSeries_Hour(t *testing.T) {
	counts := map[time.Time]int64{minutesAgo(2): 4, minutesAgo(0).Add(10 * time.Second): 7, minutesAgo(60): 100, minutesAgo(-1): 100}
	points := resolveLayout(t, WindowHour).BuildSeries(counts, now)
	if len(points) != 60 || !points[59].Start.Equal(minutesAgo(0)) || !points[0].Start.Equal(minutesAgo(59)) {
		t.Fatalf("points = %d, first %v, last %v", len(points), points[0].Start, points[59].Start)
	}
	for index, point := range points {
		want := map[int]int64{57: 4, 59: 7}[index]
		if point.Count != want {
			t.Fatalf("point %d = %d, want %d", index, point.Count, want)
		}
	}
}

func TestBucketLayout_BuildSeries_SixHours_SumsFiveMinutes(t *testing.T) {
	counts := map[time.Time]int64{minutesAgo(5): 1, minutesAgo(7): 2, minutesAgo(9): 3}
	points := resolveLayout(t, WindowSixHours).BuildSeries(counts, now)
	if len(points) != 72 || points[70].Count != 6 || points[71].Count != 0 {
		t.Fatalf("points = %d, bucket 70 = %d, bucket 71 = %d", len(points), points[70].Count, points[71].Count)
	}
}

func resolveLayout(t *testing.T, window string) BucketLayout {
	t.Helper()
	layout, err := ResolveBucketLayout(window)
	if err != nil {
		t.Fatal(err)
	}
	return layout
}

func spreadBaseline(counts map[time.Time]int64, perWindow int64) {
	for window := range 36 {
		counts[minutesAgo(10+window*10)] = perWindow
	}
}

func TestDetectSpike_Cases(t *testing.T) {
	cases := []struct {
		name     string
		recent   int64
		baseline int64
		want     bool
	}{
		{name: "19 without baseline", recent: 19, baseline: 0, want: false},
		{name: "20 without baseline", recent: 20, baseline: 0, want: true},
		{name: "30 over average 10", recent: 30, baseline: 10, want: true},
		{name: "29 over average 10", recent: 29, baseline: 10, want: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			counts := map[time.Time]int64{minutesAgo(0): testCase.recent - 1, minutesAgo(9): 1, minutesAgo(400): 1000}
			spreadBaseline(counts, testCase.baseline)
			spike, isSpike := DetectSpike("w1", counts, now)
			if isSpike != testCase.want {
				t.Fatalf("spike = %v, want %v", isSpike, testCase.want)
			}
			if isSpike && (spike.WatchID != "w1" || spike.RecentCount != testCase.recent ||
				spike.BaselineAverage != float64(testCase.baseline) || !spike.DetectedAt.Equal(now)) {
				t.Fatalf("spike = %+v", spike)
			}
		})
	}
}
