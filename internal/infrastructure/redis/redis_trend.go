package redis

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const (
	trendKeyPrefix      = "radar:trend:"
	trendSeenPrefix     = "radar:trend-seen:"
	activeWatchesKey    = "radar:active-watches"
	spikeKeyPrefix      = "radar:spike:"
	trendLifetime       = 48 * time.Hour
	spikeMarkerLifetime = 2 * time.Hour
	activeWatchLifetime = time.Hour
	dayLayout           = "20060102"
	hourLayout          = "2006010215"
	minutesPerHour      = 60
)

type TrendStore struct {
	client *goredis.Client
	script *goredis.Script
	clock  nowReader
}

type dayBuckets struct {
	key     string
	fields  []string
	minutes []time.Time
}

func NewTrendStore(connection *Connection, clock nowReader) TrendStore {
	return TrendStore{client: connection.client, script: connection.scripts["trend.lua"], clock: clock}
}

func (s TrendStore) IncrementBuckets(ctx context.Context, increments []trend.Increment) error {
	pipeline := s.client.Pipeline()
	for _, increment := range increments {
		member := increment.TenantID + ":" + increment.WatchID
		minute := increment.Minute.UTC()
		keys := []string{trendSeenPrefix + member + ":" + increment.Fingerprint, buildDayKey(member, minute), activeWatchesKey}
		s.script.Eval(ctx, pipeline, keys, minute.Hour()*minutesPerHour+minute.Minute(), member, readMinuteScore(minute), int64(trendLifetime.Seconds()))
	}
	_, err := pipeline.Exec(ctx)
	return wrapError("incrementing trend buckets", err)
}

func (s TrendStore) ReadBuckets(ctx context.Context, query trending.BucketQuery) (map[time.Time]int64, error) {
	counts := map[time.Time]int64{}
	for _, day := range groupMinutesByDay(query) {
		values, err := s.client.HMGet(ctx, day.key, day.fields...).Result()
		if err != nil {
			return nil, wrapError("reading trend buckets", err)
		}
		if err := day.collectCounts(values, counts); err != nil {
			return nil, wrapError("parsing trend buckets", err)
		}
	}
	return counts, nil
}

func (d dayBuckets) collectCounts(values []any, counts map[time.Time]int64) error {
	var errs error
	for index, value := range values {
		text, isSet := value.(string)
		if !isSet {
			continue
		}
		count, err := strconv.ParseInt(text, 10, 64)
		counts[d.minutes[index]], errs = count, errors.Join(errs, err)
	}
	return errs
}

func (s TrendStore) ListActiveWatches(ctx context.Context, since time.Time) ([]trending.ActiveWatch, error) {
	expired := strconv.FormatInt(readMinuteScore(s.clock.Now().Add(-activeWatchLifetime)), 10)
	pipeline := s.client.Pipeline()
	pipeline.ZRemRangeByScore(ctx, activeWatchesKey, "-inf", "("+expired)
	listed := pipeline.ZRangeByScore(ctx, activeWatchesKey, &goredis.ZRangeBy{Min: strconv.FormatInt(readMinuteScore(since), 10), Max: "+inf"})
	if _, err := pipeline.Exec(ctx); err != nil {
		return nil, wrapError("listing active watches", err)
	}
	watches := make([]trending.ActiveWatch, 0, len(listed.Val()))
	for _, member := range listed.Val() {
		tenantID, watchID, _ := strings.Cut(member, ":")
		watches = append(watches, trending.ActiveWatch{TenantID: tenantID, WatchID: watchID})
	}
	return watches, nil
}

func (s TrendStore) IsSpikePublished(ctx context.Context, watch trending.ActiveWatch, hour time.Time) (bool, error) {
	count, err := s.client.Exists(ctx, buildSpikeKey(watch, hour)).Result()
	return count == 1, wrapError("checking spike marker", err)
}

func (s TrendStore) RecordSpikePublished(ctx context.Context, watch trending.ActiveWatch, hour time.Time) error {
	return wrapError("recording spike marker", s.client.Set(ctx, buildSpikeKey(watch, hour), "1", spikeMarkerLifetime).Err())
}

func groupMinutesByDay(query trending.BucketQuery) []dayBuckets {
	member := query.TenantID + ":" + query.WatchID
	days := []dayBuckets{}
	for minute := query.From.UTC().Truncate(time.Minute); minute.Before(query.To); minute = minute.Add(time.Minute) {
		key := buildDayKey(member, minute)
		if len(days) == 0 || days[len(days)-1].key != key {
			days = append(days, dayBuckets{key: key})
		}
		current := &days[len(days)-1]
		current.fields = append(current.fields, strconv.Itoa(minute.Hour()*minutesPerHour+minute.Minute()))
		current.minutes = append(current.minutes, minute)
	}
	return days
}

func buildDayKey(member string, minute time.Time) string {
	return trendKeyPrefix + member + ":" + minute.UTC().Format(dayLayout)
}

func buildSpikeKey(watch trending.ActiveWatch, hour time.Time) string {
	return spikeKeyPrefix + watch.TenantID + ":" + watch.WatchID + ":" + hour.UTC().Format(hourLayout)
}

func readMinuteScore(moment time.Time) int64 {
	return moment.Unix() / int64(time.Minute/time.Second)
}
