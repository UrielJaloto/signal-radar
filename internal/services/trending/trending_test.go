package trending

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
)

var (
	now      = time.Date(2026, 1, 2, 14, 30, 0, 0, time.UTC)
	errStore = errors.New("store failed")
)

type trendingFakes struct {
	counts       map[ActiveWatch]map[time.Time]int64
	active       []ActiveWatch
	recorded     map[ActiveWatch]time.Time
	published    []Spike
	queries      []BucketQuery
	readError    error
	listError    error
	checkError   error
	recordError  error
	publishError error
}

func newTrendingFakes() *trendingFakes {
	return &trendingFakes{counts: map[ActiveWatch]map[time.Time]int64{}, recorded: map[ActiveWatch]time.Time{}}
}

func (f *trendingFakes) ReadBuckets(_ context.Context, query BucketQuery) (map[time.Time]int64, error) {
	f.queries = append(f.queries, query)
	return f.counts[ActiveWatch{TenantID: query.TenantID, WatchID: query.WatchID}], f.readError
}

func (f *trendingFakes) ListActiveWatches(context.Context, time.Time) ([]ActiveWatch, error) {
	return f.active, f.listError
}

func (f *trendingFakes) IsSpikePublished(_ context.Context, watch ActiveWatch, hour time.Time) (bool, error) {
	recorded, isRecorded := f.recorded[watch]
	return isRecorded && recorded.Equal(hour), f.checkError
}

func (f *trendingFakes) RecordSpikePublished(_ context.Context, watch ActiveWatch, hour time.Time) error {
	if f.recordError != nil {
		return f.recordError
	}
	f.recorded[watch] = hour
	return nil
}

func (f *trendingFakes) PublishSpike(_ context.Context, spike Spike) error {
	if f.publishError != nil {
		return f.publishError
	}
	f.published = append(f.published, spike)
	return nil
}

func (f *trendingFakes) Now() time.Time { return now }

func newService(fakes *trendingFakes) *Service {
	return NewService(fakes, fakes, fakes)
}

var (
	spiking = ActiveWatch{TenantID: "t1", WatchID: "w1"}
	flat    = ActiveWatch{TenantID: "t1", WatchID: "w2"}
)

func spikingFakes() *trendingFakes {
	fakes := newTrendingFakes()
	fakes.active = []ActiveWatch{spiking, flat}
	fakes.counts[spiking] = map[time.Time]int64{now.Add(-time.Minute): 50, now.Add(-3 * time.Hour): 10}
	fakes.counts[flat] = map[time.Time]int64{now.Add(-time.Minute): 1}
	return fakes
}

func TestService_ReadSeries_Cases(t *testing.T) {
	cases := []struct {
		name      string
		input     SeriesInput
		readError error
		points    int
		err       error
	}{
		{name: "1h with data", input: SeriesInput{TenantID: "t1", WatchID: "w1", Window: trend.WindowHour}, points: 60},
		{name: "bad", input: SeriesInput{TenantID: "t1", WatchID: "w1", Window: "bad"}, err: trend.ErrInvalidWindow},
		{name: "missing tenant", input: SeriesInput{WatchID: "w1", Window: trend.WindowHour}, err: ErrMissingTenant},
		{name: "missing watch", input: SeriesInput{TenantID: "t1", Window: trend.WindowHour}, err: ErrMissingWatch},
		{name: "reader error", input: SeriesInput{TenantID: "t1", WatchID: "w1", Window: trend.WindowHour}, readError: errStore, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := spikingFakes()
			fakes.readError = testCase.readError
			points, err := newService(fakes).ReadSeries(context.Background(), testCase.input)
			if !errors.Is(err, testCase.err) || len(points) != testCase.points {
				t.Fatalf("points = %d, error = %v", len(points), err)
			}
			if err == nil && (fakes.queries[0].TenantID != "t1" || !fakes.queries[0].From.Equal(now.Add(-time.Hour)) || points[58].Count != 50) {
				t.Fatalf("query = %+v, last = %+v", fakes.queries[0], points[58])
			}
		})
	}
}

func TestService_PublishSpikes_Cases(t *testing.T) {
	fakes := spikingFakes()
	service := newService(fakes)
	published, err := service.PublishSpikes(context.Background())
	if err != nil || published != 1 || fakes.published[0].WatchID != "w1" || fakes.published[0].TenantID != "t1" || !fakes.published[0].Hour.Equal(now.Truncate(time.Hour)) {
		t.Fatalf("published = %d, spikes = %+v, error = %v", published, fakes.published, err)
	}
	if !fakes.recorded[spiking].Equal(now.Truncate(time.Hour)) || !fakes.queries[0].From.Equal(now.Add(-370*time.Minute)) {
		t.Fatalf("recorded = %v, query = %+v", fakes.recorded, fakes.queries[0])
	}
	if published, err := service.PublishSpikes(context.Background()); err != nil || published != 0 || len(fakes.published) != 1 {
		t.Fatalf("second run published = %d, error = %v", published, err)
	}
}

func TestService_PublishSpikes_Failures(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(fakes *trendingFakes)
	}{
		{name: "publish fails", prepare: func(fakes *trendingFakes) { fakes.publishError = errStore }},
		{name: "list fails", prepare: func(fakes *trendingFakes) { fakes.listError = errStore }},
		{name: "read fails", prepare: func(fakes *trendingFakes) { fakes.readError = errStore }},
		{name: "check fails", prepare: func(fakes *trendingFakes) { fakes.checkError = errStore }},
		{name: "record fails", prepare: func(fakes *trendingFakes) { fakes.recordError = errStore }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := spikingFakes()
			testCase.prepare(fakes)
			if _, err := newService(fakes).PublishSpikes(context.Background()); !errors.Is(err, errStore) || len(fakes.recorded) != 0 {
				t.Fatalf("error = %v, recorded = %v", err, fakes.recorded)
			}
		})
	}
}

func TestService_PublishSpikes_NoActiveWatches(t *testing.T) {
	fakes := newTrendingFakes()
	if published, err := newService(fakes).PublishSpikes(context.Background()); err != nil || published != 0 || len(fakes.queries) != 0 {
		t.Fatalf("published = %d, reads = %d, error = %v", published, len(fakes.queries), err)
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	service := newService(spikingFakes())
	if _, err := service.PublishSpikes(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	if _, err := service.ReadSeries(ctx, SeriesInput{TenantID: "t1", WatchID: "w1", Window: trend.WindowHour}); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}
