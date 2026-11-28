//go:build integration

package postgres

import (
	"context"
	"crypto/rand"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
)

func itoa(number uint32) string {
	return strconv.FormatUint(uint64(number), 10)
}

func TestRepositories_ClosedDatabase(t *testing.T) {
	database := buildClosedDatabase(t)
	ctx := context.Background()
	cipher := buildTestCipher(t, secret.PurposeRuleSecretStorage, rand.Reader)
	rules := NewRuleRepository(database, cipher, NewOutboxWriter(database, cipher, fixtureTopics))
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	store := NewOutboxStore(database, fixtureTopics)
	calls := map[string]func() error{
		"find watch": func() error { _, _, err := NewWatchRepository(database).FindWatch(ctx, tenantA, "x"); return err },
		"list watches": func() error {
			_, _, err := NewWatchRepository(database).ListWatches(ctx, tenantA, page.Cursor{}, 1)
			return err
		},
		"delete watch": func() error { return NewWatchRepository(database).DeleteWatch(ctx, tenantA, "x") },
		"update key":   func() error { return NewAPIKeyRepository(database).UpdateKey(ctx, buildFixtureKey(t, tenantA, 1)) },
		"save rule":    func() error { return rules.SaveRule(ctx, rule, change) },
		"delete rule":  func() error { return rules.DeleteRule(ctx, tenantA, rule.ID(), change) },
		"acquire lead": func() error { _, err := store.AcquireLeadership(ctx); return err },
		"wait events":  func() error { return store.WaitForEvents(ctx) },
		"publish watch": func() error {
			return NewOutboxWriter(database, cipher, fixtureTopics).PublishWatchChange(ctx, buildFixtureWatchChange(false))
		},
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Fatalf("%s on a closed database succeeded", name)
		}
	}
}

func TestScanners_RejectUnexpectedColumns(t *testing.T) {
	database := connectRole(t, "radar", "radar_api")
	query := rowQuery{statement: "SELECT 1"}
	rules := NewRuleRepository(database, buildTestCipher(t, secret.PurposeRuleSecretStorage, rand.Reader), OutboxWriter{})
	scans := map[string]func() error{
		"member": func() error { _, _, err := findOne(context.Background(), database, query, scanMember); return err },
		"entry":  func() error { _, _, err := findOne(context.Background(), database, query, scanEntry); return err },
		"watch":  func() error { _, _, err := findOne(context.Background(), database, query, scanWatch); return err },
		"key":    func() error { _, _, err := findOne(context.Background(), database, query, scanKey); return err },
		"rule":   func() error { _, _, err := findOne(context.Background(), database, query, rules.scanRule); return err },
	}
	for name, scan := range scans {
		if err := scan(); err == nil {
			t.Fatalf("%s scanner accepted a single integer column", name)
		}
	}
}

func TestReadNullableTime_Cases(t *testing.T) {
	moment := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("BRT", -3*3600))
	if !readNullableTime(nil).IsZero() || readNullableTime(&moment).Location() != time.UTC {
		t.Fatal("readNullableTime misbehaved")
	}
	if toNullableTime(time.Time{}) != nil || toNullableText("") != nil || toTextArray(nil) == nil {
		t.Fatal("nullable conversions misbehaved")
	}
}
