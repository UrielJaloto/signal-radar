//go:build integration

package postgres

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/deliverylog"
)

func buildFixtureDelivery(t *testing.T, tenantID, ruleID string, number int) alert.Delivery {
	t.Helper()
	delivery, err := alert.NewDelivery(alert.DeliveryInput{
		ID: buildFixtureID(number), RuleID: ruleID, TenantID: tenantID, Fingerprint: fmt.Sprintf("f%03d", number),
		Payload: []byte(`{"n": ` + fmt.Sprint(number) + `}`), CreatedAt: fixtureTime.Add(time.Duration(number) * time.Second),
	})
	if err != nil {
		t.Fatalf("delivery: %v", err)
	}
	return delivery
}

func prepareDeliveries(t *testing.T, count int) (testDatabase, DeliveryRepository) {
	t.Helper()
	migrated := migrateTestDatabase(t)
	repository := NewDeliveryRepository(migrated.connect(t, "radar_alert"))
	deliveries := []alert.Delivery{}
	for number := range count {
		deliveries = append(deliveries, buildFixtureDelivery(t, tenantA, buildFixtureID(500), number))
	}
	if created, err := repository.CreateDeliveries(context.Background(), deliveries); err != nil || created != count {
		t.Fatalf("created = %d, error = %v", created, err)
	}
	return migrated, repository
}

func claimFixtureDeliveries(t *testing.T, repository DeliveryRepository, now time.Time) []string {
	t.Helper()
	claimed, err := repository.ClaimDueDeliveries(context.Background(), alerting.ClaimRequest{Now: now, Limit: 10, Lease: time.Minute})
	if err != nil {
		t.Errorf("claim: %v", err)
	}
	ids := []string{}
	for _, due := range claimed {
		ids = append(ids, due.Delivery.ID())
	}
	return ids
}

func TestDeliveryRepository_CreateDeliveries_Dedup(t *testing.T) {
	_, repository := prepareDeliveries(t, 0)
	batch := []alert.Delivery{
		buildFixtureDelivery(t, tenantA, buildFixtureID(500), 1), buildFixtureDelivery(t, tenantB, buildFixtureID(501), 2),
	}
	duplicate := buildFixtureDelivery(t, tenantA, buildFixtureID(500), 1)
	if created, err := repository.CreateDeliveries(context.Background(), batch); err != nil || created != 2 {
		t.Fatalf("created = %d, error = %v", created, err)
	}
	if created, err := repository.CreateDeliveries(context.Background(), []alert.Delivery{duplicate}); err != nil || created != 0 {
		t.Fatalf("duplicate created = %d, error = %v", created, err)
	}
}

func TestDeliveryRepository_Claim_SkipLocked(t *testing.T) {
	_, repository := prepareDeliveries(t, 10)
	results := make([][]string, 2)
	var group sync.WaitGroup
	for index := range results {
		group.Go(func() { results[index] = claimFixtureDeliveries(t, repository, fixtureTime.Add(time.Hour)) })
	}
	group.Wait()
	union := append(slices.Clone(results[0]), results[1]...)
	slices.Sort(union)
	if len(slices.Compact(union)) != 10 || len(results[0])+len(results[1]) != 10 {
		t.Fatalf("claims = %v", results)
	}
}

func TestDeliveryRepository_Claim_RecoversStuck(t *testing.T) {
	_, repository := prepareDeliveries(t, 1)
	now := fixtureTime.Add(time.Hour)
	if first := claimFixtureDeliveries(t, repository, now); len(first) != 1 {
		t.Fatalf("first claim = %v", first)
	}
	if during := claimFixtureDeliveries(t, repository, now.Add(30*time.Second)); len(during) != 0 {
		t.Fatalf("claim during the lease = %v", during)
	}
	if after := claimFixtureDeliveries(t, repository, now.Add(2*time.Minute)); len(after) != 1 {
		t.Fatalf("claim after the lease = %v", after)
	}
}

func TestDeliveryRepository_SaveDelivery_OnlyWhileSending(t *testing.T) {
	migrated, repository := prepareDeliveries(t, 1)
	claimed, err := repository.ClaimDueDeliveries(context.Background(), alerting.ClaimRequest{Now: fixtureTime.Add(time.Hour), Limit: 1, Lease: time.Minute})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %d, error = %v", len(claimed), err)
	}
	delivery := claimed[0].Delivery
	if err := delivery.RecordSuccess(fixtureTime.Add(time.Hour)); err != nil {
		t.Fatalf("success: %v", err)
	}
	if err := repository.SaveDelivery(context.Background(), delivery); err != nil {
		t.Fatalf("save: %v", err)
	}
	stale := buildFixtureDelivery(t, tenantA, buildFixtureID(500), 0)
	if err := repository.SaveDelivery(context.Background(), stale); err != nil {
		t.Fatalf("save stale: %v", err)
	}
	if count := countRows(t, migrated, "SELECT count(*) FROM alerting.delivery WHERE status = 'succeeded' AND attempts = 1"); count != 1 {
		t.Fatalf("succeeded deliveries = %d", count)
	}
	statuses, err := repository.ListRecentStatuses(context.Background(), buildFixtureID(500), 5)
	if err != nil || !slices.Equal(statuses, []string{alert.DeliverySucceeded}) {
		t.Fatalf("statuses = %v, error = %v", statuses, err)
	}
}

func TestDeliveryRepository_ListDeliveries_Page(t *testing.T) {
	migrated, _ := prepareDeliveries(t, 3)
	database := migrated.connect(t, "radar_alert")
	var first, rest []deliverylog.DeliveryView
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		repository := NewDeliveryRepository(database)
		var err error
		first, err = repository.ListDeliveries(ctx, deliverylog.DeliveryQuery{TenantID: tenantA, RuleID: buildFixtureID(500), Limit: 2})
		if err != nil {
			return err
		}
		cursor, _ := page.NewCursor(first[1].CreatedAt, first[1].ID)
		rest, err = repository.ListDeliveries(ctx, deliverylog.DeliveryQuery{TenantID: tenantA, RuleID: buildFixtureID(500), Cursor: cursor, Limit: 2})
		return err
	})
	if err != nil || len(first) != 2 || len(rest) != 1 || first[0].ID != buildFixtureID(2) || rest[0].ID != buildFixtureID(0) {
		t.Fatalf("first = %+v, rest = %+v, error = %v", first, rest, err)
	}
}

func TestDeliveryRepository_ClaimRejectsUnexpectedColumns(t *testing.T) {
	database := connectRole(t, "radar", "radar_alert")
	rows, _ := database.pool.Query(context.Background(), "SELECT 1")
	defer rows.Close()
	rows.Next()
	if _, err := scanDueDelivery(rows); err == nil {
		t.Fatal("scanDueDelivery accepted a single integer column")
	}
}
