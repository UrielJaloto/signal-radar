//go:build integration

package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
)

func buildFixtureWatchChange(isDeleted bool) catalog.WatchChange {
	return catalog.WatchChange{TenantID: tenantA, WatchID: buildFixtureID(1), IsDeleted: isDeleted, Watch: catalog.WatchOutput{
		ID: buildFixtureID(1), Name: "Go jobs", Query: "go", Sources: []string{"github"}, Languages: []string{"en"},
		IsEnabled: true, CreatedAt: fixtureTime, UpdatedAt: fixtureTime,
	}}
}

func buildFixtureWriter(t *testing.T, database *Database) OutboxWriter {
	t.Helper()
	return NewOutboxWriter(database, buildTestCipher(t, secret.PurposeRuleSecretTransport, rand.Reader), fixtureTopics)
}

func TestOutboxWriter_PublishWatchChange_InTransaction(t *testing.T) {
	migrated, database := prepareCatalog(t)
	writer, errWork := buildFixtureWriter(t, database), errors.New("work failed")
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		return errors.Join(writer.PublishWatchChange(ctx, buildFixtureWatchChange(false)), errWork)
	})
	if count := countRows(t, migrated, "SELECT count(*) FROM catalog.outbox"); !errors.Is(err, errWork) || count != 0 {
		t.Fatalf("error = %v, outbox rows = %d", err, count)
	}
}

func TestOutboxStore_ClaimEvents_RoundTrip(t *testing.T) {
	fixture := prepareRules(t)
	writer := buildFixtureWriter(t, fixture.database)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	err := runInTenant(fixture.database, tenantA, func(ctx context.Context) error {
		return errors.Join(writer.PublishWatchChange(ctx, buildFixtureWatchChange(false)), fixture.repository.SaveRule(ctx, rule, change),
			writer.PublishWatchChange(ctx, buildFixtureWatchChange(true)))
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	store := NewOutboxStore(fixture.database, fixtureTopics)
	events, err := store.ClaimEvents(context.Background(), 10)
	if err != nil || len(events) != 3 || events[0].ID >= events[1].ID {
		t.Fatalf("events = %+v, error = %v", events, err)
	}
	assertEqual(t, events[0].Watch, outbox.WatchEvent{
		TenantID: tenantA, WatchID: buildFixtureID(1), Name: "Go jobs", Query: "go", Sources: []string{"github"},
		Languages: []string{"en"}, IsEnabled: true, ChangedAt: fixtureTime,
	})
	if ruleEvent := events[1].Rule; ruleEvent.RuleID != rule.ID() || ruleEvent.Filters.Topic != "jobs" || string(ruleEvent.SecretCiphertext) == fixtureSecret {
		t.Fatalf("rule event = %+v", ruleEvent)
	}
	if !events[2].IsTombstone || events[2].Key != tenantA+":"+buildFixtureID(1) {
		t.Fatalf("tombstone = %+v", events[2])
	}
	if err := store.DeleteEvents(context.Background(), []int64{events[0].ID, events[1].ID}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if remaining, err := store.ClaimEvents(context.Background(), 10); err != nil || len(remaining) != 1 {
		t.Fatalf("remaining = %d, error = %v", len(remaining), err)
	}
}

func TestOutboxStore_ClaimEvents_CorruptedPayload(t *testing.T) {
	for _, topic := range []string{fixtureTopics.Watches, fixtureTopics.AlertRules} {
		migrated, database := prepareCatalog(t)
		migrated.seed(t, "INSERT INTO catalog.outbox (topic, key, payload, is_tombstone) VALUES ('"+topic+"', 'k', '\"text\"', false)")
		if _, err := NewOutboxStore(database, fixtureTopics).ClaimEvents(context.Background(), 10); err == nil {
			t.Fatalf("corrupted payload on %s was decoded", topic)
		}
	}
}

func TestOutboxStore_Leadership(t *testing.T) {
	migrated, database := prepareCatalog(t)
	first, second := NewOutboxStore(database, fixtureTopics), NewOutboxStore(migrated.connect(t, "radar_api"), fixtureTopics)
	steps := []struct {
		store *OutboxStore
		want  bool
	}{{first, true}, {second, false}, {first, true}}
	for index, step := range steps {
		if isLeader, err := step.store.AcquireLeadership(context.Background()); err != nil || isLeader != step.want {
			t.Fatalf("step %d: leader = %t, error = %v", index, isLeader, err)
		}
	}
	if err := errors.Join(first.ReleaseLeadership(context.Background()), first.ReleaseLeadership(context.Background())); err != nil {
		t.Fatalf("release: %v", err)
	}
	isLeader, err := second.AcquireLeadership(context.Background())
	if releaseError := second.ReleaseLeadership(context.Background()); err != nil || releaseError != nil || !isLeader {
		t.Fatalf("second after release: leader = %t, error = %v, release error = %v", isLeader, err, releaseError)
	}
}

func TestOutboxStore_AcquireLeadership_LostConnection(t *testing.T) {
	migrated, database := prepareCatalog(t)
	store := NewOutboxStore(database, fixtureTopics)
	if isLeader, err := store.AcquireLeadership(context.Background()); err != nil || !isLeader {
		t.Fatalf("acquire: leader = %t, error = %v", isLeader, err)
	}
	migrated.seed(t, "SELECT pg_terminate_backend("+itoa(store.leader.Conn().PgConn().PID())+")")
	if isLeader, err := store.AcquireLeadership(context.Background()); err != nil || isLeader {
		t.Fatalf("after the connection was lost: leader = %t, error = %v", isLeader, err)
	}
}

func TestOutboxStore_WaitForEvents_Notified(t *testing.T) {
	_, database := prepareCatalog(t)
	writer, store := buildFixtureWriter(t, database), NewOutboxStore(database, fixtureTopics)
	var isDone atomic.Bool
	go func() {
		for !isDone.Load() {
			_ = writer.PublishWatchChange(context.Background(), buildFixtureWatchChange(true))
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := store.WaitForEvents(ctx)
	isDone.Store(true)
	if err != nil {
		t.Fatalf("wait: %v", err)
	}
}

func TestOutboxStore_WaitForEvents_Cases(t *testing.T) {
	_, database := prepareCatalog(t)
	store := NewOutboxStore(database, fixtureTopics)
	if err := store.WaitForEvents(context.Background()); err != nil {
		t.Fatalf("quiet wait: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := store.WaitForEvents(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled wait: error = %v", err)
	}
}

func TestOutboxStore_WaitForEvents_DeadConnection(t *testing.T) {
	migrated, database := prepareCatalog(t)
	store := NewOutboxStore(database, fixtureTopics)
	if err := database.pool.QueryRow(context.Background(), "SELECT 1").Scan(new(int)); err != nil {
		t.Fatalf("warm pool: %v", err)
	}
	migrated.seed(t, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND usename = 'radar_api'")
	if err := store.WaitForEvents(context.Background()); err == nil {
		t.Fatal("wait on a dead connection succeeded")
	}
}
