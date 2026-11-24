package rulebook

import (
	"context"
	"errors"
	"maps"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var (
	now           = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clientAddress = netip.MustParseAddr("203.0.113.7")
	errStore      = errors.New("store failed")
	signingSecret = strings.Repeat("aZ0-_", 8) + "abc"
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "database unavailable" }
func (unavailableError) Unavailable() bool { return true }

type rulebookStore struct {
	rules        map[string]alert.Rule
	entries      []audit.Entry
	changes      []RuleChange
	extraCount   int
	runs         int
	locks        int
	isInRun      bool
	countInRun   bool
	isRolledBack bool
	findError    error
	saveError    error
	secretError  error
	idSequence   int
	failures     map[string]error
}

func newRulebookStore() *rulebookStore {
	return &rulebookStore{rules: map[string]alert.Rule{}}
}

func (r *rulebookStore) SaveRule(_ context.Context, rule alert.Rule, change RuleChange) error {
	if r.saveError != nil {
		return r.saveError
	}
	r.rules[rule.ID()] = rule
	r.changes = append(r.changes, change)
	return nil
}

func (r *rulebookStore) DeleteRule(_ context.Context, _, id string, change RuleChange) error {
	if err := r.failures["DeleteRule"]; err != nil {
		return err
	}
	delete(r.rules, id)
	r.changes = append(r.changes, change)
	return nil
}

func (r *rulebookStore) FindRule(_ context.Context, tenantID, id string) (alert.Rule, bool, error) {
	if r.findError != nil {
		return alert.Rule{}, false, r.findError
	}
	found, isFound := r.rules[id]
	if !isFound || found.TenantID() != tenantID {
		return alert.Rule{}, false, nil
	}
	return found, true, nil
}

func (r *rulebookStore) ListRules(_ context.Context, tenantID string, _ page.Cursor, _ page.Limit) ([]alert.Rule, page.Cursor, error) {
	if err := r.failures["ListRules"]; err != nil {
		return nil, page.Cursor{}, err
	}
	listed := []alert.Rule{}
	for _, found := range r.rules {
		if found.TenantID() == tenantID {
			listed = append(listed, found)
		}
	}
	return listed, page.Cursor{}, nil
}

func (r *rulebookStore) CountRules(_ context.Context, tenantID string) (int, error) {
	if err := r.failures["CountRules"]; err != nil {
		return 0, err
	}
	r.countInRun = r.isInRun && r.locks > 0
	count := r.extraCount
	for _, found := range r.rules {
		if found.TenantID() == tenantID {
			count++
		}
	}
	return count, nil
}

func (r *rulebookStore) RecordEntry(_ context.Context, entry audit.Entry) error {
	if err := r.failures["RecordEntry"]; err != nil {
		return err
	}
	r.entries = append(r.entries, entry)
	return nil
}

func (r *rulebookStore) Run(ctx context.Context, _ string, work func(context.Context) error) error {
	r.runs++
	r.isInRun = true
	defer func() { r.isInRun = false }()
	savedRules := maps.Clone(r.rules)
	savedEntries, savedChanges := len(r.entries), len(r.changes)
	if err := work(ctx); err != nil {
		r.rules = savedRules
		r.entries, r.changes = r.entries[:savedEntries], r.changes[:savedChanges]
		r.isRolledBack = true
		return err
	}
	return nil
}

func (r *rulebookStore) LockTenant(context.Context) error {
	if err := r.failures["LockTenant"]; err != nil {
		return err
	}
	r.locks++
	return nil
}

func (r *rulebookStore) GenerateID() string {
	r.idSequence++
	return "id" + strconv.Itoa(r.idSequence)
}

func (r *rulebookStore) Now() time.Time { return now }

func (r *rulebookStore) IssueSecret() (string, error) {
	return signingSecret, r.secretError
}

func newService(store *rulebookStore) *Service {
	return NewService(store, store, store, store, store)
}

func userActor(t *testing.T, tenantID, role string) actor.Actor {
	t.Helper()
	requester, err := actor.NewUserActor(actor.UserInput{TenantID: tenantID, UserID: "u1", Role: role, RequestID: "r1", ClientAddress: clientAddress})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func keyActor(t *testing.T, scope string) actor.Actor {
	t.Helper()
	requester, err := actor.NewKeyActor(actor.KeyInput{TenantID: "t1", APIKeyID: "k1", RequestID: "r1", Scopes: []string{scope}})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func validCreateInput() CreateRuleInput {
	return CreateRuleInput{WatchID: "w1", Kind: alert.KindMatch, Destination: "https://hooks.example.com/x", Filters: alert.Filters{Topic: "go"}}
}

func createRule(t *testing.T, service *Service) CreatedRule {
	t.Helper()
	created, err := service.CreateRule(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
	if err != nil {
		t.Fatal(err)
	}
	return created
}

func TestService_CreateRule_Cases(t *testing.T) {
	cases := []struct {
		name       string
		requester  func(t *testing.T) actor.Actor
		input      CreateRuleInput
		extraCount int
		saveError  error
		err        error
	}{
		{name: "editor", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: validCreateInput()},
		{name: "viewer", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: validCreateInput(), err: ErrForbidden},
		{name: "key with write scope", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeWriteAlerts) }, input: validCreateInput()},
		{name: "key with read scope", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadAlerts) }, input: validCreateInput(), err: ErrForbidden},
		{name: "limit reached", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: validCreateInput(), extraCount: alert.MaximumRulesPerTenant, err: ErrRuleLimitReached},
		{name: "invalid kind", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: CreateRuleInput{WatchID: "w1", Kind: "sms", Destination: "https://hooks.example.com/x"}, err: alert.ErrInvalidKind},
		{name: "unknown watch", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: validCreateInput(), saveError: ErrWatchNotFound, err: ErrWatchNotFound},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newRulebookStore()
			store.extraCount, store.saveError = testCase.extraCount, testCase.saveError
			created, err := newService(store).CreateRule(context.Background(), testCase.requester(t), testCase.input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if testCase.extraCount > 0 && !store.countInRun {
				t.Fatal("count did not run after the lock inside the transaction")
			}
			if err == nil && (created.Secret != signingSecret || store.changes[0].Secret != signingSecret || store.entries[0].Action() != audit.ActionAlertRuleCreated) {
				t.Fatalf("created = %+v, changes = %+v", created, store.changes)
			}
		})
	}
}

func TestService_CreateRule_SecretFailure(t *testing.T) {
	store := newRulebookStore()
	store.secretError = errStore
	if _, err := newService(store).CreateRule(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput()); !errors.Is(err, errStore) || store.runs != 0 {
		t.Fatalf("error = %v, runs = %d", err, store.runs)
	}
}

func TestService_RuleOutputs_HideSecret(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	found, err := service.FindRule(context.Background(), userActor(t, "t1", tenant.RoleViewer), created.Rule.ID)
	if err != nil || strings.Contains(found.Destination+found.Kind+found.Filters.Topic, signingSecret) || store.entries[0].ResourceID() != created.Rule.ID {
		t.Fatalf("found = %+v, error = %v", found, err)
	}
}

func TestService_UpdateRule_EveryField(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	editor := userActor(t, "t1", tenant.RoleEditor)
	destination, filters, isEnabled := "https://hooks.example.com/y", alert.Filters{Topic: "rust"}, false
	updated, err := service.UpdateRule(context.Background(), editor, UpdateRuleInput{ID: created.Rule.ID, Destination: &destination, Filters: &filters, IsEnabled: &isEnabled})
	if err != nil || updated.Destination != destination || updated.Filters.Topic != "rust" || updated.IsEnabled {
		t.Fatalf("updated = %+v, error = %v", updated, err)
	}
	isEnabled = true
	if updated, _ = service.UpdateRule(context.Background(), editor, UpdateRuleInput{ID: created.Rule.ID, IsEnabled: &isEnabled}); !updated.IsEnabled {
		t.Fatal("rule not enabled")
	}
	if store.entries[len(store.entries)-1].Action() != audit.ActionAlertRuleUpdated {
		t.Fatalf("entries = %+v", store.entries)
	}
}

func TestService_UpdateRule_Failures(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	editor := userActor(t, "t1", tenant.RoleEditor)
	destination, filters := "ftp://hooks.example.com", alert.Filters{Sentiment: "angry"}
	cases := []struct {
		name      string
		requester actor.Actor
		input     UpdateRuleInput
		err       error
	}{
		{name: "foreign tenant", requester: userActor(t, "t2", tenant.RoleEditor), input: UpdateRuleInput{ID: created.Rule.ID}, err: ErrRuleNotFound},
		{name: "invalid destination", requester: editor, input: UpdateRuleInput{ID: created.Rule.ID, Destination: &destination}, err: alert.ErrBlockedDestination},
		{name: "invalid filters", requester: editor, input: UpdateRuleInput{ID: created.Rule.ID, Filters: &filters}, err: alert.ErrInvalidFilter},
		{name: "viewer", requester: userActor(t, "t1", tenant.RoleViewer), input: UpdateRuleInput{ID: created.Rule.ID}, err: ErrForbidden},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := service.UpdateRule(context.Background(), testCase.requester, testCase.input); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func TestService_DeleteRule_Cases(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	editor := userActor(t, "t1", tenant.RoleEditor)
	if err := service.DeleteRule(context.Background(), editor, created.Rule.ID); err != nil || store.entries[len(store.entries)-1].Action() != audit.ActionAlertRuleDeleted {
		t.Fatalf("error = %v", err)
	}
	if last := store.changes[len(store.changes)-1]; !last.IsDeleted || last.Secret != "" {
		t.Fatalf("change = %+v", last)
	}
	if err := service.DeleteRule(context.Background(), editor, created.Rule.ID); !errors.Is(err, ErrRuleNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrRuleNotFound)
	}
	if err := service.DeleteRule(context.Background(), userActor(t, "t1", tenant.RoleViewer), created.Rule.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
}

func TestService_FindAndListRules(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	viewer := userActor(t, "t1", tenant.RoleViewer)
	if _, err := service.FindRule(context.Background(), userActor(t, "t2", tenant.RoleViewer), created.Rule.ID); !errors.Is(err, ErrRuleNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrRuleNotFound)
	}
	if listed, err := service.ListRules(context.Background(), viewer, PageInput{}); err != nil || len(listed.Rules) != 1 {
		t.Fatalf("page = %+v, error = %v", listed, err)
	}
	if _, err := service.ListRules(context.Background(), viewer, PageInput{Limit: -1}); !errors.Is(err, page.ErrInvalidLimit) {
		t.Fatalf("error = %v, want %v", err, page.ErrInvalidLimit)
	}
	if _, err := service.ListRules(context.Background(), keyActor(t, apikey.ScopeReadWatches), PageInput{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	store.findError = unavailableError{}
	var unavailable interface{ Unavailable() bool }
	if _, err := service.FindRule(context.Background(), viewer, created.Rule.ID); !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want an unavailable error", err)
	}
}

func TestService_DisableFailingRule_Cases(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	input := FailingRuleInput{TenantID: "t1", RuleID: created.Rule.ID, RequestID: "job-1"}
	if err := service.DisableFailingRule(context.Background(), input); err != nil || store.rules[created.Rule.ID].IsEnabled() {
		t.Fatalf("error = %v", err)
	}
	last := store.entries[len(store.entries)-1]
	if last.Action() != audit.ActionAlertRuleDisabled || last.ActorID() != systemActorID || last.RequestID() != "job-1" {
		t.Fatalf("entry = %+v", last)
	}
	entries := len(store.entries)
	if err := service.DisableFailingRule(context.Background(), input); err != nil || len(store.entries) != entries {
		t.Fatalf("error = %v, entries = %d", err, len(store.entries))
	}
	if err := service.DisableFailingRule(context.Background(), FailingRuleInput{TenantID: "t1", RuleID: "missing"}); err != nil {
		t.Fatalf("error = %v", err)
	}
	store.findError = errStore
	if err := service.DisableFailingRule(context.Background(), input); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	editor := userActor(t, "t1", tenant.RoleEditor)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := []func() error{
		func() error { _, err := service.CreateRule(ctx, editor, validCreateInput()); return err },
		func() error { _, err := service.UpdateRule(ctx, editor, UpdateRuleInput{}); return err },
		func() error { return service.DeleteRule(ctx, editor, "id1") },
		func() error { _, err := service.FindRule(ctx, editor, "id1"); return err },
		func() error { _, err := service.ListRules(ctx, editor, PageInput{}); return err },
		func() error { return service.DisableFailingRule(ctx, FailingRuleInput{}) },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
	if store.runs != 0 {
		t.Fatalf("runs = %d", store.runs)
	}
}

func TestService_StoreFailures(t *testing.T) {
	cases := []struct {
		method string
		call   func(t *testing.T, service *Service, ruleID string) error
	}{
		{method: "LockTenant", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.CreateRule(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
			return err
		}},
		{method: "CountRules", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.CreateRule(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
			return err
		}},
		{method: "RecordEntry", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.CreateRule(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
			return err
		}},
		{method: "DeleteRule", call: func(t *testing.T, service *Service, ruleID string) error {
			return service.DeleteRule(context.Background(), userActor(t, "t1", tenant.RoleEditor), ruleID)
		}},
		{method: "ListRules", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.ListRules(context.Background(), userActor(t, "t1", tenant.RoleViewer), PageInput{})
			return err
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.method, func(t *testing.T) {
			store := newRulebookStore()
			service := newService(store)
			created := createRule(t, service)
			store.failures = map[string]error{testCase.method: errStore}
			if err := testCase.call(t, service, created.Rule.ID); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_DisableFailingRule_IncompleteAudit(t *testing.T) {
	store := newRulebookStore()
	service := newService(store)
	created := createRule(t, service)
	err := service.DisableFailingRule(context.Background(), FailingRuleInput{TenantID: "t1", RuleID: created.Rule.ID})
	if !errors.Is(err, audit.ErrIncompleteEntry) || !store.rules[created.Rule.ID].IsEnabled() {
		t.Fatalf("error = %v, want %v", err, audit.ErrIncompleteEntry)
	}
}
