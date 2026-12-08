//go:build integration

package redis

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/services/enrichment"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

var secretsFolder = filepath.Join("..", "..", "..", "env")

func readAdminPassword(t *testing.T) string {
	t.Helper()
	if password, isSet := os.LookupEnv("RADAR_TEST_REDIS_ADMIN_PASSWORD"); isSet {
		return password
	}
	return readSecretLine(t, filepath.Join(secretsFolder, ".env"), "RADAR_REDIS_ADMIN_PASSWORD=")
}

func readUserPassword(t *testing.T, user string) string {
	t.Helper()
	line := readSecretLine(t, filepath.Join(secretsFolder, "secrets", "redis", "users.acl"), "user "+user+" on >")
	password, _, _ := strings.Cut(line, " ")
	return password
}

func readSecretLine(t *testing.T, path, prefix string) string {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %v", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if value, isFound := strings.CutPrefix(scanner.Text(), prefix); isFound {
			return value
		}
	}
	t.Fatalf("%s has no line starting with %q", path, prefix)
	return ""
}

func connectUser(t *testing.T, user, password string) *Connection {
	t.Helper()
	config, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: filepath.Join(secretsFolder, "secrets", "tls", "redis", "ca.crt")})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	connection, err := NewConnection(ConnectionSettings{
		URL: "rediss://localhost:16379/0", Username: user, Password: password, TLS: config,
		DialTimeout: 2 * time.Second, CommandTimeout: 2 * time.Second, PoolSize: 20,
	})
	if err != nil {
		t.Fatalf("connection: %v", err)
	}
	if err := connection.Open(context.Background()); err != nil {
		t.Fatalf("redis is down, run docker compose -f env/compose.yaml up -d --wait redis: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	return connection
}

func connectAdmin(t *testing.T) *Connection {
	t.Helper()
	return connectUser(t, "radar_admin", readAdminPassword(t))
}

func buildTestKey(t *testing.T) string {
	t.Helper()
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	return "test-" + hex.EncodeToString(suffix)
}

func waitUntilAbsent(t *testing.T, connection *Connection, key string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		if count, err := connection.client.Exists(ctx, key).Result(); err == nil && count == 0 {
			return
		}
	}
	t.Fatalf("%s still exists after 5 s", key)
}

func TestLimiter_TakeToken_Burst(t *testing.T) {
	limiter, key := NewLimiter(connectAdmin(t), LimitPolicy{Rate: 2, Burst: 4}, newFakeClock()), buildTestKey(t)
	for call := range 5 {
		isAllowed, wait, err := limiter.TakeToken(context.Background(), key)
		if err != nil || isAllowed != (call < 4) || (call == 4 && wait != 500*time.Millisecond) {
			t.Fatalf("call %d: allowed = %t, wait = %v, error = %v", call, isAllowed, wait, err)
		}
	}
	if limiter.CountFallbacks() != 0 {
		t.Fatalf("fallbacks = %d", limiter.CountFallbacks())
	}
}

func TestLimiter_TakeToken_Refill(t *testing.T) {
	clock, key := newFakeClock(), buildTestKey(t)
	limiter := NewLimiter(connectAdmin(t), LimitPolicy{Rate: 2, Burst: 4}, clock)
	for range 4 {
		_, _, _ = limiter.TakeToken(context.Background(), key)
	}
	clock.Advance(time.Second)
	allowed := 0
	for range 3 {
		if isAllowed, _, _ := limiter.TakeToken(context.Background(), key); isAllowed {
			allowed++
		}
	}
	if allowed != 2 {
		t.Fatalf("allowed after one second = %d, want 2", allowed)
	}
}

func TestLimiter_TakeToken_Concurrent(t *testing.T) {
	limiter, key := NewLimiter(connectAdmin(t), LimitPolicy{Rate: 0.001, Burst: 10}, newFakeClock()), buildTestKey(t)
	var allowed atomic.Int32
	var group sync.WaitGroup
	for range 100 {
		group.Go(func() {
			if isAllowed, _, _ := limiter.TakeToken(context.Background(), key); isAllowed {
				allowed.Add(1)
			}
		})
	}
	group.Wait()
	if allowed.Load() != 10 {
		t.Fatalf("allowed = %d, want 10", allowed.Load())
	}
}

func TestLimiter_TakeToken_FractionalRate(t *testing.T) {
	limiter, key := NewLimiter(connectAdmin(t), LimitPolicy{Rate: 1.0 / 6, Burst: 1}, newFakeClock()), buildTestKey(t)
	first, _, _ := limiter.TakeToken(context.Background(), key)
	second, wait, err := limiter.TakeToken(context.Background(), key)
	if !first || second || wait != 6*time.Second || err != nil {
		t.Fatalf("first = %t, second = %t, wait = %v, error = %v", first, second, wait, err)
	}
}

func TestClassificationCache_Lifecycle(t *testing.T) {
	cache, key := NewClassificationCache(connectAdmin(t), rand.Reader), buildTestKey(t)
	result := enrichment.ClassificationResponse{Topics: []string{"go"}, Sentiment: "positive", Summary: "s", Language: "en", Classifier: "fake", ClassifiedAt: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
	claim, err := cache.ClaimClassification(context.Background(), key, time.Minute)
	if err != nil || claim.IsCached || len(claim.LeaseToken) != 32 {
		t.Fatalf("first claim = %+v, error = %v", claim, err)
	}
	if _, err := cache.ClaimClassification(context.Background(), key, time.Minute); !errors.Is(err, enrichment.ErrClassificationInProgress) {
		t.Fatalf("second claim error = %v", err)
	}
	if err := cache.StoreClassification(context.Background(), key, claim.LeaseToken, result); err != nil {
		t.Fatalf("store: %v", err)
	}
	cached, err := cache.ClaimClassification(context.Background(), key, time.Minute)
	if err != nil || !cached.IsCached || cached.Classification.Summary != "s" || !cached.Classification.ClassifiedAt.Equal(result.ClassifiedAt) {
		t.Fatalf("cached claim = %+v, error = %v", cached, err)
	}
	if err := cache.ReleaseClaim(context.Background(), key, claim.LeaseToken); err != nil {
		t.Fatalf("release: %v", err)
	}
	if kept, _ := cache.ClaimClassification(context.Background(), key, time.Minute); !kept.IsCached {
		t.Fatal("release after store removed the result")
	}
}

func TestClassificationCache_StaleToken(t *testing.T) {
	connection, key := connectAdmin(t), buildTestKey(t)
	cache := NewClassificationCache(connection, rand.Reader)
	first, err := cache.ClaimClassification(context.Background(), key, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	waitUntilAbsent(t, connection, classificationKeyPrefix+key)
	second, err := cache.ClaimClassification(context.Background(), key, time.Minute)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if err := cache.ReleaseClaim(context.Background(), key, first.LeaseToken); err != nil {
		t.Fatalf("stale release: %v", err)
	}
	if err := cache.StoreClassification(context.Background(), key, first.LeaseToken, enrichment.ClassificationResponse{}); !errors.Is(err, enrichment.ErrLeaseLost) {
		t.Fatalf("stale store error = %v", err)
	}
	if value, _ := connection.client.Get(context.Background(), classificationKeyPrefix+key).Result(); value != "lease:"+second.LeaseToken {
		t.Fatalf("value = %q, want the second lease", value)
	}
}

func TestClassificationCache_LeaseExpires(t *testing.T) {
	connection, key := connectAdmin(t), buildTestKey(t)
	cache := NewClassificationCache(connection, rand.Reader)
	if _, err := cache.ClaimClassification(context.Background(), key, 100*time.Millisecond); err != nil {
		t.Fatalf("claim: %v", err)
	}
	waitUntilAbsent(t, connection, classificationKeyPrefix+key)
	if claim, err := cache.ClaimClassification(context.Background(), key, time.Minute); err != nil || claim.LeaseToken == "" {
		t.Fatalf("claim after expiry = %+v, error = %v", claim, err)
	}
}

func TestClassificationCache_CorruptedValue(t *testing.T) {
	connection, key := connectAdmin(t), buildTestKey(t)
	if err := connection.client.Set(context.Background(), classificationKeyPrefix+key, "not json", time.Minute).Err(); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := NewClassificationCache(connection, rand.Reader).ClaimClassification(context.Background(), key, time.Minute); err == nil {
		t.Fatal("corrupted cached value was decoded")
	}
}

func TestSessionRevoker_RoundTrip(t *testing.T) {
	connection, session := connectAdmin(t), buildTestKey(t)
	revoker := NewSessionRevoker(connection)
	until := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	t.Cleanup(func() { connection.client.Del(context.Background(), revokedSessionPrefix+session) })
	if isRevoked, err := revoker.IsRevoked(context.Background(), session); err != nil || isRevoked {
		t.Fatalf("before: revoked = %t, error = %v", isRevoked, err)
	}
	if err := revoker.RevokeSession(context.Background(), session, until); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	isRevoked, err := revoker.IsRevoked(context.Background(), session)
	expiry, _ := connection.client.PExpireTime(context.Background(), revokedSessionPrefix+session).Result()
	if err != nil || !isRevoked || expiry != time.Duration(until.UnixMilli())*time.Millisecond {
		t.Fatalf("revoked = %t, expiry = %v, error = %v", isRevoked, expiry, err)
	}
}

func TestNewConnection_ACLDeniesForeignKeys(t *testing.T) {
	connection := connectUser(t, "radar_enrich", readUserPassword(t, "radar_enrich"))
	err := connection.client.Set(context.Background(), rateKeyPrefix+buildTestKey(t), "1", time.Minute).Err()
	if err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("error = %v, want NOPERM", err)
	}
}

func TestTrendStore_RoundTrip(t *testing.T) {
	store, tenantID := NewTrendStore(connectAdmin(t), newFakeClock()), buildTestKey(t)
	midnight := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	increments := []trend.Increment{
		{TenantID: tenantID, WatchID: "w1", Fingerprint: "f1", Minute: midnight.Add(-time.Minute)},
		{TenantID: tenantID, WatchID: "w1", Fingerprint: "f2", Minute: midnight},
		{TenantID: tenantID, WatchID: "w1", Fingerprint: "f3", Minute: midnight},
		{TenantID: tenantID, WatchID: "w1", Fingerprint: "f4", Minute: midnight.Add(2 * time.Minute)},
	}
	if err := store.IncrementBuckets(context.Background(), increments); err != nil {
		t.Fatalf("increment: %v", err)
	}
	counts, err := store.ReadBuckets(context.Background(), trending.BucketQuery{TenantID: tenantID, WatchID: "w1", From: midnight.Add(-time.Hour), To: midnight.Add(time.Hour)})
	want := map[time.Time]int64{midnight.Add(-time.Minute): 1, midnight: 2, midnight.Add(2 * time.Minute): 1}
	if err != nil || len(counts) != len(want) || counts[midnight] != 2 || counts[midnight.Add(-time.Minute)] != 1 || counts[midnight.Add(2*time.Minute)] != 1 {
		t.Fatalf("counts = %v, error = %v", counts, err)
	}
}

func TestTrendStore_IncrementBuckets_Idempotent(t *testing.T) {
	store, tenantID := NewTrendStore(connectAdmin(t), newFakeClock()), buildTestKey(t)
	minute := time.Date(2026, 1, 3, 10, 0, 0, 0, time.UTC)
	increment := trend.Increment{TenantID: tenantID, WatchID: "w1", Fingerprint: "f1", Minute: minute}
	for range 2 {
		if err := store.IncrementBuckets(context.Background(), []trend.Increment{increment}); err != nil {
			t.Fatalf("increment: %v", err)
		}
	}
	counts, err := store.ReadBuckets(context.Background(), trending.BucketQuery{TenantID: tenantID, WatchID: "w1", From: minute, To: minute.Add(time.Minute)})
	if err != nil || counts[minute] != 1 {
		t.Fatalf("counts = %v, error = %v", counts, err)
	}
}

func TestTrendStore_ReadBuckets_TenantInKey(t *testing.T) {
	store, tenantID := NewTrendStore(connectAdmin(t), newFakeClock()), buildTestKey(t)
	minute := time.Date(2026, 1, 3, 10, 0, 0, 0, time.UTC)
	if err := store.IncrementBuckets(context.Background(), []trend.Increment{{TenantID: tenantID, WatchID: "w1", Fingerprint: "f1", Minute: minute}}); err != nil {
		t.Fatalf("increment: %v", err)
	}
	counts, err := store.ReadBuckets(context.Background(), trending.BucketQuery{TenantID: tenantID + "-other", WatchID: "w1", From: minute, To: minute.Add(time.Minute)})
	if err != nil || len(counts) != 0 {
		t.Fatalf("counts = %v, error = %v", counts, err)
	}
}

func TestTrendStore_ListActiveWatches(t *testing.T) {
	clock, tenantID := newFakeClock(), buildTestKey(t)
	store := NewTrendStore(connectAdmin(t), clock)
	now := clock.Now()
	increments := []trend.Increment{
		{TenantID: tenantID, WatchID: "old", Fingerprint: "f1", Minute: now.Add(-2 * time.Hour)},
		{TenantID: tenantID, WatchID: "new", Fingerprint: "f2", Minute: now},
	}
	if err := store.IncrementBuckets(context.Background(), increments); err != nil {
		t.Fatalf("increment: %v", err)
	}
	watches, err := store.ListActiveWatches(context.Background(), now.Add(-time.Minute))
	if err != nil || !containsWatch(watches, trending.ActiveWatch{TenantID: tenantID, WatchID: "new"}) || containsWatch(watches, trending.ActiveWatch{TenantID: tenantID, WatchID: "old"}) {
		t.Fatalf("watches = %v, error = %v", watches, err)
	}
}

func containsWatch(watches []trending.ActiveWatch, wanted trending.ActiveWatch) bool {
	for _, watch := range watches {
		if watch == wanted {
			return true
		}
	}
	return false
}

func TestTrendStore_SpikeMarker(t *testing.T) {
	store := NewTrendStore(connectAdmin(t), newFakeClock())
	watch, hour := trending.ActiveWatch{TenantID: buildTestKey(t), WatchID: "w1"}, time.Date(2026, 1, 3, 10, 0, 0, 0, time.UTC)
	before, beforeError := store.IsSpikePublished(context.Background(), watch, hour)
	recordError := store.RecordSpikePublished(context.Background(), watch, hour)
	after, afterError := store.IsSpikePublished(context.Background(), watch, hour)
	if before || !after || errors.Join(beforeError, recordError, afterError) != nil {
		t.Fatalf("before = %t, after = %t, errors = %v %v %v", before, after, beforeError, recordError, afterError)
	}
}

func TestFeedItemStore_RoundTrip(t *testing.T) {
	store, prefix := NewFeedItemStore(connectAdmin(t)), buildTestKey(t)
	fingerprints := []string{prefix + "-a", prefix + "-b"}
	unseen, err := store.ListSeen(context.Background(), fingerprints)
	if err != nil || unseen[fingerprints[0]] || unseen[fingerprints[1]] || len(unseen) != 2 {
		t.Fatalf("unseen = %v, error = %v", unseen, err)
	}
	if err := store.RecordSeen(context.Background(), fingerprints); err != nil {
		t.Fatalf("record: %v", err)
	}
	if seen, err := store.ListSeen(context.Background(), fingerprints); err != nil || !seen[fingerprints[0]] || !seen[fingerprints[1]] {
		t.Fatalf("seen = %v, error = %v", seen, err)
	}
}

func TestCursorStore_RoundTrip(t *testing.T) {
	store, source := NewCursorStore(connectAdmin(t)), buildTestKey(t)
	if cursor, err := store.ReadCursor(context.Background(), source); err != nil || cursor != "" {
		t.Fatalf("unset cursor = %q, error = %v", cursor, err)
	}
	if err := store.WriteCursor(context.Background(), source, "c-42"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if cursor, err := store.ReadCursor(context.Background(), source); err != nil || cursor != "c-42" {
		t.Fatalf("cursor = %q, error = %v", cursor, err)
	}
}

func TestDocumentHistoryStore_RoundTrip(t *testing.T) {
	connection, targetKey := connectAdmin(t), buildTestKey(t)
	store := NewDocumentHistoryStore(connection)
	if older, newer, err := store.ReadSnapshots(context.Background(), targetKey); err != nil || older != nil || newer != nil {
		t.Fatalf("unset = %v, %v, error = %v", older, newer, err)
	}
	if err := store.WriteSnapshots(context.Background(), targetKey, []string{"a"}, []string{"a", "b"}); err != nil {
		t.Fatalf("write: %v", err)
	}
	older, newer, err := store.ReadSnapshots(context.Background(), targetKey)
	if err != nil || !slices.Equal(older, []string{"a"}) || !slices.Equal(newer, []string{"a", "b"}) {
		t.Fatalf("snapshots = %v, %v, error = %v", older, newer, err)
	}
	if err := connection.client.Set(context.Background(), documentHistoryPrefix+targetKey, "{", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ReadSnapshots(context.Background(), targetKey); err == nil {
		t.Fatal("corrupt history was accepted")
	}
}

func TestDocumentHistoryStore_ReadSnapshots_ReportsStoreFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := NewDocumentHistoryStore(connectAdmin(t)).ReadSnapshots(ctx, buildTestKey(t)); err == nil {
		t.Fatal("a failed read was reported as an empty history")
	}
}

func TestLease_TryAcquire_OneHolderUntilExpiry(t *testing.T) {
	connection, name := connectAdmin(t), buildTestKey(t)
	first, second := NewLease(connection, name, 300*time.Millisecond), NewLease(connection, name, 300*time.Millisecond)
	for _, step := range []struct {
		lease    Lease
		isLeader bool
	}{{first, true}, {second, false}, {first, true}} {
		if isLeader, err := step.lease.TryAcquire(context.Background()); err != nil || isLeader != step.isLeader {
			t.Fatalf("holder %s: leader = %v, error = %v", step.lease.holder, isLeader, err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		isLeader, err := second.TryAcquire(context.Background())
		if err != nil {
			t.Fatalf("after expiry: %v", err)
		}
		if isLeader {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the lease never expired for the second holder")
		}
		<-time.After(50 * time.Millisecond)
	}
}

func TestLease_Release_FreesOnlyItsOwnHold(t *testing.T) {
	connection, name := connectAdmin(t), buildTestKey(t)
	first, second := NewLease(connection, name, time.Minute), NewLease(connection, name, time.Minute)
	if isLeader, err := first.TryAcquire(context.Background()); err != nil || !isLeader {
		t.Fatalf("first: leader = %v, error = %v", isLeader, err)
	}
	if err := second.Release(context.Background()); err != nil {
		t.Fatalf("foreign release: %v", err)
	}
	if isLeader, err := second.TryAcquire(context.Background()); err != nil || isLeader {
		t.Fatalf("after foreign release: leader = %v, error = %v", isLeader, err)
	}
	if err := first.Release(context.Background()); err != nil {
		t.Fatalf("own release: %v", err)
	}
	if isLeader, err := second.TryAcquire(context.Background()); err != nil || !isLeader {
		t.Fatalf("after own release: leader = %v, error = %v", isLeader, err)
	}
}

func TestLease_ReleaseOnShutdown_FreesTheHoldWhenStopped(t *testing.T) {
	connection, name := connectAdmin(t), buildTestKey(t)
	holder, successor := NewLease(connection, name, time.Minute), NewLease(connection, name, time.Minute)
	if _, err := holder.TryAcquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	stop()
	if err := holder.ReleaseOnShutdown(ctx); err != nil {
		t.Fatalf("release on shutdown: %v", err)
	}
	if isLeader, err := successor.TryAcquire(context.Background()); err != nil || !isLeader {
		t.Fatalf("successor: leader = %v, error = %v", isLeader, err)
	}
}

func TestLease_Release_ReportsStoreFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := NewLease(connectAdmin(t), buildTestKey(t), time.Minute).Release(ctx); err == nil {
		t.Fatal("a failed release was reported as done")
	}
}

func TestTrendStore_ReadBuckets_CorruptBucketReturnsParseError(t *testing.T) {
	connection, tenantID := connectAdmin(t), buildTestKey(t)
	store := NewTrendStore(connection, newFakeClock())
	minute := time.Date(2026, 1, 3, 10, 0, 0, 0, time.UTC)
	day := buildDayKey(tenantID+":w1", minute)
	t.Cleanup(func() { connection.client.Del(context.Background(), day) })
	if err := connection.client.HSet(context.Background(), day, "600", "seven").Err(); err != nil {
		t.Fatalf("writing corrupt bucket: %v", err)
	}
	_, err := store.ReadBuckets(context.Background(), trending.BucketQuery{TenantID: tenantID, WatchID: "w1", From: minute, To: minute.Add(time.Minute)})
	var syntax *strconv.NumError
	if !errors.As(err, &syntax) {
		t.Fatalf("error = %v, want a parse error", err)
	}
}
