package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
	"github.com/UrielJaloto/signal-radar/internal/services/matching"
)

var startedAt = time.Date(2026, 3, 14, 9, 0, 0, 0, time.UTC)

func buildID(number int) string {
	return fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", number)
}

func buildWatch(t *testing.T, tenant, id int) watch.Watch {
	t.Helper()
	built, err := watch.NewWatch(watch.WatchInput{
		ID: buildID(id), TenantID: buildID(tenant), Name: "go", QueryText: "golang", Sources: []string{"hackernews"},
		Languages: []string{"en"}, IsEnabled: true, CreatedAt: startedAt,
	})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	return built
}

func buildRule(t *testing.T, tenant, watchNumber, id int, isEnabled bool) alert.Rule {
	t.Helper()
	built, err := alert.NewRule(alert.RuleInput{
		ID: buildID(id), TenantID: buildID(tenant), WatchID: buildID(watchNumber), Kind: alert.KindMatch,
		Destination: "https://hooks.example.com/radar", Secret: strings.Repeat("s", 43), IsEnabled: isEnabled, CreatedAt: startedAt,
	})
	if err != nil {
		t.Fatalf("rule: %v", err)
	}
	return built
}

func ruleKey(rule alert.Rule) alerting.RuleKey {
	return alerting.RuleKey{TenantID: rule.TenantID(), RuleID: rule.ID()}
}

func TestShutdownState_CheckNotDraining_Cases(t *testing.T) {
	state := NewShutdownState()
	if err := state.CheckNotDraining(context.Background()); err != nil {
		t.Fatalf("before notify: %v", err)
	}
	for range 2 {
		state.NotifyShutdown()
		if err := state.CheckNotDraining(context.Background()); !errors.Is(err, ErrDraining) {
			t.Fatalf("after notify: %v", err)
		}
	}
}

func TestWatchStore_ApplyWatches_Cases(t *testing.T) {
	store := NewWatchStore()
	first, second := buildWatch(t, 1, 10), buildWatch(t, 1, 11)
	if watches := store.ApplyWatches([]watch.Watch{second, first}, nil); len(watches) != 2 || watches[0].ID() != first.ID() {
		t.Fatalf("after upserts = %d", len(watches))
	}
	removal := matching.WatchKey{TenantID: first.TenantID(), WatchID: first.ID()}
	if watches := store.ApplyWatches(nil, []matching.WatchKey{removal}); len(watches) != 1 || watches[0].ID() != second.ID() {
		t.Fatalf("after removal = %d", len(watches))
	}
	if watches := store.ApplyWatches(nil, []matching.WatchKey{removal}); len(watches) != 1 {
		t.Fatalf("after missing removal = %d", len(watches))
	}
}

func TestWatchStore_Matcher_StartsEmpty(t *testing.T) {
	store := NewWatchStore()
	if count := store.Matcher().WatchCount(); count != 0 {
		t.Fatalf("empty matcher has %d watches", count)
	}
}

func TestWatchStore_Concurrent(t *testing.T) {
	store := NewWatchStore()
	built := buildWatch(t, 1, 10)
	var group sync.WaitGroup
	for worker := range 20 {
		group.Add(1)
		go func() {
			defer group.Done()
			watches := store.ApplyWatches([]watch.Watch{built}, nil)
			if worker%2 == 0 {
				store.ReplaceMatcher(match.NewMatcher(watches))
			}
			_ = store.Matcher()
		}()
	}
	group.Wait()
	if store.Matcher().WatchCount() != 1 {
		t.Fatal("matcher lost the watch")
	}
}

func TestRuleStore_ListRules_ByWatch(t *testing.T) {
	store := NewRuleStore()
	tenantA, onSecondWatch, tenantB := buildRule(t, 1, 10, 20, true), buildRule(t, 1, 11, 21, true), buildRule(t, 2, 10, 22, true)
	store.ApplyRules([]alert.Rule{tenantA, onSecondWatch, tenantB}, nil)
	rules := store.ListRules(buildID(1), buildID(10))
	if len(rules) != 1 || rules[0].ID() != tenantA.ID() {
		t.Fatalf("rules = %d", len(rules))
	}
	moved := buildRule(t, 1, 11, 20, true)
	store.ApplyRules([]alert.Rule{moved}, nil)
	if len(store.ListRules(buildID(1), buildID(10))) != 0 || len(store.ListRules(buildID(1), buildID(11))) != 2 {
		t.Fatal("rule index not updated when the rule moved to another watch")
	}
	if found, isFound := store.FindRule(ruleKey(tenantB)); !isFound || found.ID() != tenantB.ID() {
		t.Fatal("rule of tenant B not found")
	}
}

func TestRuleStore_ListEnabledRules_Cases(t *testing.T) {
	store := NewRuleStore()
	enabled, other, disabled := buildRule(t, 1, 10, 20, true), buildRule(t, 1, 10, 21, true), buildRule(t, 1, 10, 22, false)
	store.ApplyRules([]alert.Rule{enabled, other, disabled}, nil)
	if rules := store.ListEnabledRules(); len(rules) != 2 {
		t.Fatalf("enabled = %d", len(rules))
	}
	store.RemoveRule(ruleKey(enabled))
	store.RemoveRule(ruleKey(enabled))
	if rules := store.ListEnabledRules(); len(rules) != 1 || rules[0].ID() != other.ID() {
		t.Fatalf("enabled after removal = %d", len(rules))
	}
	store.ApplyRules(nil, []alerting.RuleKey{ruleKey(other), ruleKey(disabled)})
	if _, isFound := store.FindRule(ruleKey(other)); isFound || len(store.ListRules(buildID(1), buildID(10))) != 0 {
		t.Fatal("removed rules still listed")
	}
}

func buildRecords(count int, receivedAt time.Time) []archiving.ArchivedRecord {
	records := make([]archiving.ArchivedRecord, count)
	for index := range records {
		records[index] = archiving.ArchivedRecord{Offset: int64(index), ReceivedAt: receivedAt}
	}
	return records
}

func TestBatchStore_AppendRecords_Cases(t *testing.T) {
	store := NewBatchStore()
	if size := store.AppendRecords(1, buildRecords(2, startedAt)); size != 2 {
		t.Fatalf("size = %d", size)
	}
	if size := store.AppendRecords(1, buildRecords(3, startedAt)); size != 5 {
		t.Fatalf("size = %d", size)
	}
	if size := store.AppendRecords(3, nil); size != 0 {
		t.Fatalf("empty append size = %d", size)
	}
	if records := store.TakeBatch(1); len(records) != 5 {
		t.Fatalf("taken = %d", len(records))
	}
	if records := store.TakeBatch(1); len(records) != 0 {
		t.Fatalf("partition 1 not emptied: %d", len(records))
	}
	if records := store.TakeBatch(9); records != nil {
		t.Fatalf("unknown partition = %v", records)
	}
}

func TestBatchStore_ListDueBatches(t *testing.T) {
	store := NewBatchStore()
	store.AppendRecords(2, buildRecords(1, startedAt.Add(5*time.Minute)))
	store.AppendRecords(1, buildRecords(1, startedAt))
	if due := store.ListDueBatches(startedAt.Add(time.Minute)); len(due) != 1 || due[0] != 1 {
		t.Fatalf("due = %v", due)
	}
}

func TestBatchStore_DropPartitions(t *testing.T) {
	store := NewBatchStore()
	store.AppendRecords(1, buildRecords(2, startedAt))
	store.DropPartitions([]int32{1})
	store.DropPartitions([]int32{1})
	if _, isOpen := store.FindFirstReceivedAt(1); isOpen {
		t.Fatal("partition 1 still open")
	}
}

func TestBatchStore_FindFirstReceivedAt_Cases(t *testing.T) {
	store := NewBatchStore()
	store.AppendRecords(1, buildRecords(1, startedAt))
	store.AppendRecords(1, buildRecords(1, startedAt.Add(time.Minute)))
	if first, isOpen := store.FindFirstReceivedAt(1); !isOpen || !first.Equal(startedAt) {
		t.Fatalf("first = %v, open = %v", first, isOpen)
	}
	if _, isOpen := store.FindFirstReceivedAt(9); isOpen {
		t.Fatal("partition 9 open")
	}
}

func TestSubscriptionHub_SlowConsumer(t *testing.T) {
	hub := NewSubscriptionHub()
	slow, _ := hub.AddSubscription(live.SubscriptionRequest{TenantID: "tenant-1", WatchIDs: []string{"watch-1"}})
	healthy, _ := hub.AddSubscription(live.SubscriptionRequest{TenantID: "tenant-1"})
	for index := range subscriptionBuffer {
		if !slow.TrySend([]byte{byte(index)}) {
			t.Fatalf("send %d refused", index)
		}
	}
	if slow.TrySend([]byte("overflow")) {
		t.Fatal("full subscription accepted a send")
	}
	select {
	case <-slow.Done():
	default:
		t.Fatal("slow subscription not done")
	}
	if !errors.Is(slow.Err(), live.ErrSlowConsumer) || slow.TrySend([]byte("late")) {
		t.Fatalf("err = %v", slow.Err())
	}
	if !healthy.TrySend([]byte("ok")) || string(<-healthy.Events()) != "ok" {
		t.Fatal("healthy subscription stopped receiving")
	}
	if ids := slow.WatchIDs(); len(ids) != 1 || ids[0] != "watch-1" {
		t.Fatalf("watch ids = %v", ids)
	}
}

func TestSubscriptionHub_Limit(t *testing.T) {
	hub := NewSubscriptionHub()
	request := live.SubscriptionRequest{TenantID: "tenant-1", MaximumPerTenant: 2}
	for range 2 {
		if _, err := hub.AddSubscription(request); err != nil {
			t.Fatalf("add: %v", err)
		}
	}
	if _, err := hub.AddSubscription(request); !errors.Is(err, live.ErrTooManySubscriptions) {
		t.Fatalf("third add error = %v", err)
	}
	if len(hub.ListSubscriptions("tenant-1")) != 2 || len(hub.ListSubscriptions("tenant-2")) != 0 {
		t.Fatal("unexpected subscription count")
	}
}

type foreignSubscription struct{ live.Subscription }

func TestSubscriptionHub_RemoveSubscription_Idempotent(t *testing.T) {
	hub := NewSubscriptionHub()
	added, _ := hub.AddSubscription(live.SubscriptionRequest{TenantID: "tenant-1"})
	hub.RemoveSubscription(added)
	hub.RemoveSubscription(added)
	hub.RemoveSubscription(foreignSubscription{})
	if len(hub.ListSubscriptions("tenant-1")) != 0 || added.Err() != nil || added.TrySend([]byte("x")) {
		t.Fatal("removed subscription still active")
	}
}

func TestSubscriptionHub_Concurrent(t *testing.T) {
	hub := NewSubscriptionHub()
	var group sync.WaitGroup
	for worker := range 50 {
		group.Add(1)
		go func() {
			defer group.Done()
			added, err := hub.AddSubscription(live.SubscriptionRequest{TenantID: fmt.Sprintf("tenant-%d", worker%3)})
			if err != nil {
				return
			}
			for _, listed := range hub.ListSubscriptions(fmt.Sprintf("tenant-%d", worker%3)) {
				listed.TrySend([]byte("event"))
			}
			hub.RemoveSubscription(added)
		}()
	}
	group.Wait()
}
