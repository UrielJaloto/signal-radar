package redis

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

type fakeClock struct {
	mutex sync.Mutex
	now   time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(duration)
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("no randomness") }

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func buildClosedPortConnection(t *testing.T) *Connection {
	t.Helper()
	connection, err := NewConnection(ConnectionSettings{
		URL: "rediss://127.0.0.1:1/0", TLS: &tls.Config{MinVersion: tls.VersionTLS13},
		DialTimeout: 200 * time.Millisecond, CommandTimeout: 200 * time.Millisecond, PoolSize: 1,
	})
	if err != nil {
		t.Fatalf("connection: %v", err)
	}
	return connection
}

func TestNewConnection_RefusesInvalidURLs(t *testing.T) {
	if _, err := NewConnection(ConnectionSettings{URL: "redis://localhost:6379"}); !errors.Is(err, ErrPlainTextConnection) {
		t.Fatalf("plain text: error = %v", err)
	}
	if _, err := NewConnection(ConnectionSettings{URL: "rediss://localhost:6379/notanumber"}); err == nil {
		t.Fatal("invalid database number accepted")
	}
}

func TestConnection_Open_Unavailable(t *testing.T) {
	connection := buildClosedPortConnection(t)
	var unavailable *resilience.UnavailableError
	if err := connection.Open(context.Background()); !errors.As(err, &unavailable) || unavailable.Dependency != "redis" || connection.Name() != "redis" {
		t.Fatalf("error = %v", err)
	}
	_ = connection.Close(context.Background())
}

func TestLimiter_TakeToken_FallbackWhenDown(t *testing.T) {
	limiter := NewLimiter(buildClosedPortConnection(t), LimitPolicy{Rate: 2, Burst: 4}, newFakeClock())
	for call := range 5 {
		isAllowed, wait, err := limiter.TakeToken(context.Background(), "client")
		if err != nil || isAllowed != (call < 4) || (call == 4 && wait != 500*time.Millisecond) {
			t.Fatalf("call %d: allowed = %t, wait = %v, error = %v", call, isAllowed, wait, err)
		}
	}
	if limiter.CountFallbacks() != 5 {
		t.Fatalf("fallbacks = %d, want 5", limiter.CountFallbacks())
	}
}

func TestLocalBuckets_Evicts(t *testing.T) {
	clock := newFakeClock()
	buckets := &localBuckets{buckets: map[string]*localBucket{}, policy: LimitPolicy{Rate: 1, Burst: 1}, clock: clock}
	for key := range maximumLocalKeys + 1 {
		buckets.takeToken(strconv.Itoa(key))
	}
	if len(buckets.buckets) != maximumLocalKeys {
		t.Fatalf("size = %d, want %d", len(buckets.buckets), maximumLocalKeys)
	}
	clock.Advance(localIdleLimit + time.Second)
	buckets.takeToken("fresh")
	if len(buckets.buckets) != 1 {
		t.Fatalf("size after idle eviction = %d, want 1", len(buckets.buckets))
	}
}

func TestWrapError_Cases(t *testing.T) {
	var unavailable *resilience.UnavailableError
	if wrapError("op", nil) != nil || errors.As(wrapError("op", errors.New("denied")), &unavailable) || !errors.As(wrapError("op", io.EOF), &unavailable) {
		t.Fatal("wrapError misbehaved")
	}
}

func TestClassificationCache_ClaimClassification_NoRandomness(t *testing.T) {
	cache := NewClassificationCache(buildClosedPortConnection(t), failingReader{})
	if _, err := cache.ClaimClassification(context.Background(), "key", time.Second); err == nil {
		t.Fatal("claim without randomness succeeded")
	}
}

func TestStores_Unavailable(t *testing.T) {
	connection := buildClosedPortConnection(t)
	ctx := context.Background()
	cache := NewClassificationCache(connection, zeroReader{})
	trends := NewTrendStore(connection, newFakeClock())
	calls := map[string]func() error{
		"claim":          func() error { _, err := cache.ClaimClassification(ctx, "k", time.Second); return err },
		"store":          func() error { return cache.StoreClassification(ctx, "k", "t", classificationRecord{}.buildResponse()) },
		"read buckets":   func() error { _, err := trends.ReadBuckets(ctx, bucketQueryOf(time.Minute)); return err },
		"active watches": func() error { _, err := trends.ListActiveWatches(ctx, time.Time{}); return err },
		"seen":           func() error { _, err := NewFeedItemStore(connection).ListSeen(ctx, []string{"f"}); return err },
		"lease":          func() error { _, err := NewLease(connection, "probe", time.Second).TryAcquire(ctx); return err },
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Fatalf("%s on a closed port succeeded", name)
		}
	}
}

type zeroReader struct{}

func (zeroReader) Read(buffer []byte) (int, error) {
	clear(buffer)
	return len(buffer), nil
}

func bucketQueryOf(span time.Duration) trending.BucketQuery {
	from := newFakeClock().Now()
	return trending.BucketQuery{TenantID: "tenant", WatchID: "watch", From: from, To: from.Add(span)}
}

func TestClassificationCache_StoreClassification_RefusesATimeJSONCannotWrite(t *testing.T) {
	result := enrichment.ClassificationResponse{Sentiment: "neutral", ClassifiedAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}
	err := ClassificationCache{}.StoreClassification(context.Background(), "content", "lease", result)
	var marshalError *json.MarshalerError
	if !errors.As(err, &marshalError) {
		t.Fatalf("error = %v, want a marshaler error", err)
	}
}

func TestDayBuckets_CollectCounts_ParsesCountsAndReportsCorruptValues(t *testing.T) {
	first, second := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC), time.Date(2026, 3, 1, 10, 1, 0, 0, time.UTC)
	day := dayBuckets{minutes: []time.Time{first, second, first.Add(2 * time.Minute)}}
	counts := map[time.Time]int64{}
	err := day.collectCounts([]any{"7", nil, "seven"}, counts)
	var syntax *strconv.NumError
	if !errors.As(err, &syntax) || counts[first] != 7 {
		t.Fatalf("counts = %v, error = %v", counts, err)
	}
	if _, isSet := counts[second]; isSet {
		t.Fatalf("missing bucket counted: %v", counts)
	}
}

func TestLoadScripts_LoadsEveryEmbeddedScript(t *testing.T) {
	scripts, err := loadScripts()
	names := []string{"classification_claim.lua", "classification_release.lua", "classification_store.lua", "lease.lua", "lease_release.lua", "limiter.lua", "trend.lua"}
	if err != nil || len(scripts) != len(names) {
		t.Fatalf("scripts = %d, error = %v", len(scripts), err)
	}
	for _, name := range names {
		if scripts[name] == nil {
			t.Fatalf("script %s missing", name)
		}
	}
}
