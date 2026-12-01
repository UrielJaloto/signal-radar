//go:build integration

package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

var fixtureSecret = strings.Repeat("s", 43)

var fixtureTopics = OutboxTopics{Watches: "catalog.watches", AlertRules: "catalog.alert-rules"}

type ruleFixture struct {
	migrated   testDatabase
	database   *Database
	repository RuleRepository
	transport  secret.Cipher
}

func prepareRules(t *testing.T) ruleFixture {
	t.Helper()
	migrated, database := prepareCatalog(t)
	saveFixtureWatches(t, database, buildFixtureWatch(t, tenantA, 1, "Go jobs"))
	transport := buildTestCipher(t, secret.PurposeRuleSecretTransport, rand.Reader)
	writer := NewOutboxWriter(database, transport, fixtureTopics)
	repository := NewRuleRepository(database, buildTestCipher(t, secret.PurposeRuleSecretStorage, rand.Reader), writer)
	return ruleFixture{migrated: migrated, database: database, repository: repository, transport: transport}
}

func buildFixtureRule(t *testing.T, tenantID, watchID string, number int) (alert.Rule, rulebook.RuleChange) {
	t.Helper()
	rule, err := alert.NewRule(alert.RuleInput{
		ID: buildFixtureID(number), TenantID: tenantID, WatchID: watchID, Kind: alert.KindMatch,
		Destination: "https://hooks.example.com/radar", Filters: alert.Filters{Sentiment: "positive", Topic: "jobs"},
		Secret: fixtureSecret, IsEnabled: true, CreatedAt: fixtureTime,
	})
	if err != nil {
		t.Fatalf("rule: %v", err)
	}
	change := rulebook.RuleChange{TenantID: tenantID, RuleID: rule.ID(), Secret: fixtureSecret, Rule: rulebook.RuleOutput{
		ID: rule.ID(), WatchID: watchID, Kind: rule.Kind(), Destination: rule.Destination().String(),
		Filters: rule.Filters(), IsEnabled: true, CreatedAt: fixtureTime, UpdatedAt: fixtureTime,
	}}
	return rule, change
}

func (f ruleFixture) saveRule(rule alert.Rule, change rulebook.RuleChange) error {
	return runInTenant(f.database, rule.TenantID(), func(ctx context.Context) error { return f.repository.SaveRule(ctx, rule, change) })
}

func TestRuleRepository_SaveRule_RoundTrip(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	rule.Disable(fixtureTime.Add(time.Second))
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("update: %v", err)
	}
	err := runInTenant(fixture.database, tenantA, func(ctx context.Context) error {
		found, isFound, findError := fixture.repository.FindRule(ctx, tenantA, rule.ID())
		listed, _, listError := fixture.repository.ListRules(ctx, tenantA, page.Cursor{}, page.DefaultLimit)
		count, countError := fixture.repository.CountRules(ctx, tenantA)
		if !isFound || len(listed) != 1 || count != 1 {
			t.Fatalf("found = %t, listed = %d, count = %d", isFound, len(listed), count)
		}
		assertEqual(t, found, rule)
		return errors.Join(findError, listError, countError)
	})
	if err != nil {
		t.Fatalf("find: %v", err)
	}
}

func TestRuleRepository_FindRule_OutsideTransaction(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	found, isFound, err := fixture.repository.FindRule(context.Background(), tenantA, rule.ID())
	if err != nil || !isFound {
		t.Fatalf("find without transaction: found = %t, err = %v", isFound, err)
	}
	assertEqual(t, found, rule)
}

func TestRuleRepository_SaveRule_UnknownWatch(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(404), 10)
	if err := fixture.saveRule(rule, change); !errors.Is(err, rulebook.ErrWatchNotFound) {
		t.Fatalf("error = %v, want %v", err, rulebook.ErrWatchNotFound)
	}
}

func TestRuleRepository_TenantIsolation(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	foreign, foreignChange := buildFixtureRule(t, tenantB, buildFixtureID(1), 11)
	if err := fixture.saveRule(foreign, foreignChange); !errors.Is(err, rulebook.ErrWatchNotFound) {
		t.Fatalf("rule on another tenant's watch: error = %v", err)
	}
	err := runInTenant(fixture.database, tenantB, func(ctx context.Context) error {
		_, isFound, findError := fixture.repository.FindRule(ctx, tenantB, rule.ID())
		listed, _, listError := fixture.repository.ListRules(ctx, tenantB, page.Cursor{}, page.DefaultLimit)
		if isFound || len(listed) != 0 {
			t.Fatalf("tenant B found = %t, listed = %d", isFound, len(listed))
		}
		return errors.Join(findError, listError, fixture.repository.DeleteRule(ctx, tenantB, rule.ID(), change))
	})
	if !errors.Is(err, rulebook.ErrRuleNotFound) {
		t.Fatalf("error = %v, want %v", err, rulebook.ErrRuleNotFound)
	}
}

func TestRuleRepository_SecretEncrypted(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	var stored []byte
	if err := fixture.migrated.connect(t, "postgres").pool.QueryRow(context.Background(), "SELECT secret FROM catalog.alert_rule").Scan(&stored); err != nil {
		t.Fatalf("raw secret: %v", err)
	}
	if bytes.Contains(stored, []byte(fixtureSecret)) {
		t.Fatal("secret stored in clear")
	}
}

func TestRuleRepository_SaveRule_EncryptsOutboxSecret(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	var payload string
	if err := fixture.migrated.connect(t, "postgres").pool.QueryRow(context.Background(), "SELECT payload::text FROM catalog.outbox").Scan(&payload); err != nil {
		t.Fatalf("outbox: %v", err)
	}
	events, err := NewOutboxStore(fixture.database, fixtureTopics).ClaimEvents(context.Background(), 10)
	if err != nil || len(events) != 1 || strings.Contains(payload, fixtureSecret) {
		t.Fatalf("events = %d, error = %v, payload = %s", len(events), err, payload)
	}
	if plain, err := fixture.transport.Decrypt(events[0].Rule.SecretCiphertext); err != nil || string(plain) != fixtureSecret {
		t.Fatalf("decrypted = %q, error = %v", plain, err)
	}
}

func TestRuleRepository_SaveRule_RollbackDropsEvent(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	errWork := errors.New("work failed")
	err := runInTenant(fixture.database, tenantA, func(ctx context.Context) error {
		return errors.Join(fixture.repository.SaveRule(ctx, rule, change), errWork)
	})
	rules, events := countRows(t, fixture.migrated, "SELECT count(*) FROM catalog.alert_rule"), countRows(t, fixture.migrated, "SELECT count(*) FROM catalog.outbox")
	if !errors.Is(err, errWork) || rules+events != 0 {
		t.Fatalf("error = %v, rules = %d, events = %d", err, rules, events)
	}
}

func TestRuleRepository_DeleteRule_WritesTombstone(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	change.IsDeleted = true
	if err := runInTenant(fixture.database, tenantA, func(ctx context.Context) error { return fixture.repository.DeleteRule(ctx, tenantA, rule.ID(), change) }); err != nil {
		t.Fatalf("delete: %v", err)
	}
	events, err := NewOutboxStore(fixture.database, fixtureTopics).ClaimEvents(context.Background(), 10)
	if err != nil || len(events) != 2 || !events[1].IsTombstone || events[1].Key != tenantA+":"+rule.ID() {
		t.Fatalf("events = %+v, error = %v", events, err)
	}
}

func TestRuleRepository_CipherFailures(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	broken := buildTestCipher(t, secret.PurposeRuleSecretStorage, failingReader{})
	fixture.repository = NewRuleRepository(fixture.database, broken, NewOutboxWriter(fixture.database, broken, fixtureTopics))
	if err := fixture.saveRule(rule, change); err == nil {
		t.Fatal("save with a broken storage cipher succeeded")
	}
	transportBroken := prepareRules(t)
	transportBroken.repository.outbox = NewOutboxWriter(transportBroken.database, broken, fixtureTopics)
	if err := transportBroken.saveRule(rule, change); err == nil {
		t.Fatal("save with a broken transport cipher succeeded")
	}
}

func TestRuleRepository_FindRule_WrongKey(t *testing.T) {
	fixture := prepareRules(t)
	rule, change := buildFixtureRule(t, tenantA, buildFixtureID(1), 10)
	if err := fixture.saveRule(rule, change); err != nil {
		t.Fatalf("save: %v", err)
	}
	other, err := secret.NewCipher(bytes.Repeat([]byte{8}, 32), secret.PurposeRuleSecretStorage, rand.Reader)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	reader := NewRuleRepository(fixture.database, other, fixture.repository.outbox)
	err = runInTenant(fixture.database, tenantA, func(ctx context.Context) error {
		_, _, err := reader.FindRule(ctx, tenantA, rule.ID())
		return err
	})
	if !errors.Is(err, secret.ErrDecryptionFailed) {
		t.Fatalf("error = %v, want %v", err, secret.ErrDecryptionFailed)
	}
}
