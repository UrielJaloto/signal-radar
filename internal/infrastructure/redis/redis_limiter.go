package redis

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

const (
	rateKeyPrefix    = "radar:rate:"
	localIdleLimit   = 10 * time.Minute
	maximumLocalKeys = 100_000
)

var limiterBreaker = resilience.BreakerSettings{FailureThreshold: 3, OpenDuration: 10 * time.Second, HalfOpenProbes: 1}

type LimitPolicy struct {
	Rate  float64
	Burst int
}

type Limiter struct {
	client    *goredis.Client
	script    *goredis.Script
	policy    LimitPolicy
	fallback  *localBuckets
	breaker   *resilience.Breaker
	clock     nowReader
	fallbacks atomic.Int64
}

type localBuckets struct {
	mutex   sync.Mutex
	buckets map[string]*localBucket
	policy  LimitPolicy
	clock   nowReader
}

type localBucket struct {
	bucket *resilience.TokenBucket
	usedAt time.Time
}

func NewLimiter(connection *Connection, policy LimitPolicy, clock nowReader) *Limiter {
	fallback := &localBuckets{buckets: map[string]*localBucket{}, policy: policy, clock: clock}
	return &Limiter{
		client: connection.client, script: connection.scripts["limiter.lua"], policy: policy, fallback: fallback,
		breaker: resilience.NewBreaker(limiterBreaker, clock), clock: clock,
	}
}

func (l *Limiter) TakeToken(ctx context.Context, key string) (bool, time.Duration, error) {
	rate := strconv.FormatFloat(l.policy.Rate, 'g', -1, 64)
	var result []int64
	err := l.breaker.Run(ctx, func(ctx context.Context) error {
		var err error
		result, err = l.script.Run(ctx, l.client, []string{rateKeyPrefix + key}, rate, l.policy.Burst, l.clock.Now().UnixMilli()).Int64Slice()
		return err
	})
	if err != nil {
		l.fallbacks.Add(1)
		isAllowed, wait := l.fallback.takeToken(key)
		return isAllowed, wait, nil
	}
	return result[0] == 1, time.Duration(result[1]) * time.Millisecond, nil
}

func (l *Limiter) CountFallbacks() int64 {
	return l.fallbacks.Load()
}

func (b *localBuckets) takeToken(key string) (bool, time.Duration) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	now := b.clock.Now()
	entry, isFound := b.buckets[key]
	if !isFound {
		b.evictBuckets(now)
		entry = &localBucket{bucket: resilience.NewTokenBucket(b.policy.Rate, b.policy.Burst, b.clock)}
		b.buckets[key] = entry
	}
	entry.usedAt = now
	return entry.bucket.TakeToken()
}

func (b *localBuckets) evictBuckets(now time.Time) {
	if len(b.buckets) < maximumLocalKeys {
		return
	}
	for key, entry := range b.buckets {
		if now.Sub(entry.usedAt) > localIdleLimit {
			delete(b.buckets, key)
		}
	}
	for key := range b.buckets {
		if len(b.buckets) < maximumLocalKeys {
			return
		}
		delete(b.buckets, key)
	}
}
