package catalog

import (
	"context"
	"errors"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var (
	now           = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clientAddress = netip.MustParseAddr("203.0.113.7")
	errStore      = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "database unavailable" }
func (unavailableError) Unavailable() bool { return true }

type catalogStore struct {
	watches      map[string]watch.Watch
	entries      []audit.Entry
	changes      []WatchChange
	extraCount   int
	runs         int
	locks        int
	isInRun      bool
	countInRun   bool
	isRolledBack bool
	findError    error
	saveError    error
	publishError error
	idSequence   int
	failures     map[string]error
}

func newCatalogStore() *catalogStore {
	return &catalogStore{watches: map[string]watch.Watch{}}
}

func (c *catalogStore) SaveWatch(_ context.Context, saved watch.Watch) error {
	if c.saveError != nil {
		return c.saveError
	}
	c.watches[saved.ID()] = saved
	return nil
}

func (c *catalogStore) FindWatch(_ context.Context, tenantID, id string) (watch.Watch, bool, error) {
	if c.findError != nil {
		return watch.Watch{}, false, c.findError
	}
	found, isFound := c.watches[id]
	if !isFound || found.TenantID() != tenantID {
		return watch.Watch{}, false, nil
	}
	return found, true, nil
}

func (c *catalogStore) ListWatches(_ context.Context, tenantID string, _ page.Cursor, _ page.Limit) ([]watch.Watch, page.Cursor, error) {
	if err := c.failures["ListWatches"]; err != nil {
		return nil, page.Cursor{}, err
	}
	listed := []watch.Watch{}
	for _, found := range c.watches {
		if found.TenantID() == tenantID {
			listed = append(listed, found)
		}
	}
	return listed, page.Cursor{}, nil
}

func (c *catalogStore) CountWatches(_ context.Context, tenantID string) (int, error) {
	if err := c.failures["CountWatches"]; err != nil {
		return 0, err
	}
	c.countInRun = c.isInRun && c.locks > 0
	count := c.extraCount
	for _, found := range c.watches {
		if found.TenantID() == tenantID {
			count++
		}
	}
	return count, nil
}

func (c *catalogStore) DeleteWatch(_ context.Context, _, id string) error {
	if err := c.failures["DeleteWatch"]; err != nil {
		return err
	}
	delete(c.watches, id)
	return nil
}

func (c *catalogStore) RecordEntry(_ context.Context, entry audit.Entry) error {
	if err := c.failures["RecordEntry"]; err != nil {
		return err
	}
	c.entries = append(c.entries, entry)
	return nil
}

func (c *catalogStore) PublishWatchChange(_ context.Context, change WatchChange) error {
	if c.publishError != nil {
		return c.publishError
	}
	if !c.isInRun {
		return errors.New("published outside the transaction")
	}
	c.changes = append(c.changes, change)
	return nil
}

func (c *catalogStore) Run(ctx context.Context, _ string, work func(context.Context) error) error {
	c.runs++
	c.isInRun = true
	defer func() { c.isInRun = false }()
	savedWatches := maps.Clone(c.watches)
	savedEntries, savedChanges := len(c.entries), len(c.changes)
	if err := work(ctx); err != nil {
		c.watches = savedWatches
		c.entries, c.changes = c.entries[:savedEntries], c.changes[:savedChanges]
		c.isRolledBack = true
		return err
	}
	return nil
}

func (c *catalogStore) LockTenant(context.Context) error {
	if err := c.failures["LockTenant"]; err != nil {
		return err
	}
	c.locks++
	return nil
}

func (c *catalogStore) GenerateID() string {
	c.idSequence++
	return "w" + strconv.Itoa(c.idSequence)
}

func (c *catalogStore) Now() time.Time { return now }

func newService(store *catalogStore) *Service {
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

func validCreateInput() CreateWatchInput {
	return CreateWatchInput{Name: "Go jobs", Query: "golang job", Sources: []string{"bluesky"}, IsEnabled: true}
}

func createWatch(t *testing.T, service *Service, tenantID string) WatchOutput {
	t.Helper()
	created, err := service.CreateWatch(context.Background(), userActor(t, tenantID, tenant.RoleEditor), validCreateInput())
	if err != nil {
		t.Fatal(err)
	}
	return created
}

func TestService_CreateWatch_Cases(t *testing.T) {
	cases := []struct {
		name       string
		requester  func(t *testing.T) actor.Actor
		input      CreateWatchInput
		extraCount int
		err        error
	}{
		{name: "editor", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: validCreateInput()},
		{name: "viewer", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: validCreateInput(), err: ErrForbidden},
		{name: "key with write scope", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeWriteWatches) }, input: validCreateInput()},
		{name: "key with read scope", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadWatches) }, input: validCreateInput(), err: ErrForbidden},
		{name: "limit reached", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: validCreateInput(), extraCount: 50, err: ErrWatchLimitReached},
		{name: "invalid query", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: CreateWatchInput{Name: "x", Query: "a", Sources: []string{"bluesky"}}, err: watch.ErrInvalidQuery},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newCatalogStore()
			store.extraCount = testCase.extraCount
			created, err := newService(store).CreateWatch(context.Background(), testCase.requester(t), testCase.input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if testCase.extraCount > 0 && (!store.countInRun || store.runs != 1) {
				t.Fatal("count did not run after the lock inside the transaction")
			}
			if err == nil && (created.Name != "Go jobs" || len(store.changes) != 1 || store.entries[0].Action() != audit.ActionWatchCreated) {
				t.Fatalf("output = %+v, changes = %d", created, len(store.changes))
			}
		})
	}
}

func TestService_CreateWatch_PublishesChange(t *testing.T) {
	store := newCatalogStore()
	created := createWatch(t, newService(store), "t1")
	if len(store.changes) != 1 || store.changes[0].WatchID != created.ID || store.changes[0].IsDeleted || store.changes[0].Watch.Query != created.Query {
		t.Fatalf("changes = %+v", store.changes)
	}
}

func TestService_UpdateWatch_Cases(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	editor := userActor(t, "t1", tenant.RoleEditor)
	name, query := "Rust jobs", "rust"
	renamed, err := service.UpdateWatch(context.Background(), editor, UpdateWatchInput{ID: created.ID, Name: &name})
	if err != nil || renamed.Name != name || renamed.Query != created.Query || len(store.changes) != 2 {
		t.Fatalf("output = %+v, error = %v", renamed, err)
	}
	requeried, err := service.UpdateWatch(context.Background(), editor, UpdateWatchInput{ID: created.ID, Query: &query})
	if err != nil || requeried.Query != query || requeried.Name != name || len(store.changes) != 3 {
		t.Fatalf("output = %+v, error = %v", requeried, err)
	}
	if _, err := service.UpdateWatch(context.Background(), userActor(t, "t2", tenant.RoleEditor), UpdateWatchInput{ID: created.ID, Name: &name}); !errors.Is(err, ErrWatchNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrWatchNotFound)
	}
	sources := []string{"reddit"}
	if _, err := service.UpdateWatch(context.Background(), editor, UpdateWatchInput{ID: created.ID, Sources: &sources}); !errors.Is(err, watch.ErrInvalidSource) {
		t.Fatalf("error = %v, want %v", err, watch.ErrInvalidSource)
	}
}

func TestService_UpdateWatch_EveryField(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	sources, languages, isEnabled := []string{"github", "feed"}, []string{"pt"}, false
	updated, err := service.UpdateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor),
		UpdateWatchInput{ID: created.ID, Sources: &sources, Languages: &languages, IsEnabled: &isEnabled})
	if err != nil || !slices.Equal(updated.Sources, []string{"feed", "github"}) || !slices.Equal(updated.Languages, languages) || updated.IsEnabled {
		t.Fatalf("output = %+v, error = %v", updated, err)
	}
	isEnabled = true
	updated, _ = service.UpdateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), UpdateWatchInput{ID: created.ID, IsEnabled: &isEnabled})
	if !updated.IsEnabled {
		t.Fatal("watch not enabled")
	}
}

func TestService_UpdateWatch_PublishFailure(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	store.publishError = errStore
	name := "Renamed"
	_, err := service.UpdateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), UpdateWatchInput{ID: created.ID, Name: &name})
	if !errors.Is(err, errStore) || !store.isRolledBack || store.watches[created.ID].Name() != "Go jobs" {
		t.Fatalf("error = %v, rolled back = %v", err, store.isRolledBack)
	}
}

func TestService_DeleteWatch_Cases(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	editor := userActor(t, "t1", tenant.RoleEditor)
	if err := service.DeleteWatch(context.Background(), editor, created.ID); err != nil || store.entries[len(store.entries)-1].Action() != audit.ActionWatchDeleted {
		t.Fatalf("error = %v", err)
	}
	if err := service.DeleteWatch(context.Background(), editor, created.ID); !errors.Is(err, ErrWatchNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrWatchNotFound)
	}
	if err := service.DeleteWatch(context.Background(), userActor(t, "t1", tenant.RoleViewer), created.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
}

func TestService_DeleteWatch_PublishesDeletion(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	_ = service.DeleteWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), created.ID)
	last := store.changes[len(store.changes)-1]
	if !last.IsDeleted || last.WatchID != created.ID || last.TenantID != "t1" {
		t.Fatalf("change = %+v", last)
	}
}

func TestService_FindAndListWatches(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	viewer := userActor(t, "t1", tenant.RoleViewer)
	if found, err := service.FindWatch(context.Background(), viewer, created.ID); err != nil || found.ID != created.ID {
		t.Fatalf("found = %+v, error = %v", found, err)
	}
	if _, err := service.FindWatch(context.Background(), userActor(t, "t2", tenant.RoleViewer), created.ID); !errors.Is(err, ErrWatchNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrWatchNotFound)
	}
	if listed, err := service.ListWatches(context.Background(), viewer, PageInput{}); err != nil || len(listed.Watches) != 1 {
		t.Fatalf("page = %+v, error = %v", listed, err)
	}
	if _, err := service.ListWatches(context.Background(), viewer, PageInput{Limit: -1}); !errors.Is(err, page.ErrInvalidLimit) {
		t.Fatalf("error = %v, want %v", err, page.ErrInvalidLimit)
	}
	if _, err := service.ListWatches(context.Background(), keyActor(t, apikey.ScopeReadSignals), PageInput{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	store.findError = unavailableError{}
	var unavailable interface{ Unavailable() bool }
	if _, err := service.FindWatch(context.Background(), viewer, created.ID); !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want an unavailable error", err)
	}
}

func TestService_CreateWatch_SaveFailure(t *testing.T) {
	store := newCatalogStore()
	store.saveError = errStore
	if _, err := newService(store).CreateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput()); !errors.Is(err, errStore) || len(store.changes) != 0 {
		t.Fatalf("error = %v, changes = %d", err, len(store.changes))
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	editor := userActor(t, "t1", tenant.RoleEditor)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := []func() error{
		func() error { _, err := service.CreateWatch(ctx, editor, validCreateInput()); return err },
		func() error { _, err := service.UpdateWatch(ctx, editor, UpdateWatchInput{}); return err },
		func() error { return service.DeleteWatch(ctx, editor, "w1") },
		func() error { _, err := service.FindWatch(ctx, editor, "w1"); return err },
		func() error { _, err := service.ListWatches(ctx, editor, PageInput{}); return err },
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
		call   func(t *testing.T, service *Service, watchID string) error
	}{
		{method: "LockTenant", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.CreateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
			return err
		}},
		{method: "CountWatches", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.CreateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
			return err
		}},
		{method: "RecordEntry", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.CreateWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), validCreateInput())
			return err
		}},
		{method: "DeleteWatch", call: func(t *testing.T, service *Service, watchID string) error {
			return service.DeleteWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), watchID)
		}},
		{method: "ListWatches", call: func(t *testing.T, service *Service, _ string) error {
			_, err := service.ListWatches(context.Background(), userActor(t, "t1", tenant.RoleViewer), PageInput{})
			return err
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.method, func(t *testing.T) {
			store := newCatalogStore()
			service := newService(store)
			created := createWatch(t, service, "t1")
			store.failures = map[string]error{testCase.method: errStore}
			if err := testCase.call(t, service, created.ID); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_DeleteWatch_AuditFailure(t *testing.T) {
	store := newCatalogStore()
	service := newService(store)
	created := createWatch(t, service, "t1")
	store.failures = map[string]error{"RecordEntry": errStore}
	if err := service.DeleteWatch(context.Background(), userActor(t, "t1", tenant.RoleEditor), created.ID); !errors.Is(err, errStore) || store.watches[created.ID].ID() == "" {
		t.Fatalf("error = %v", err)
	}
}

func TestService_RecordEntry_RejectsIncompleteEntry(t *testing.T) {
	if err := newService(newCatalogStore()).recordEntry(context.Background(), actor.Actor{}, audit.ActionWatchCreated, "w1"); !errors.Is(err, audit.ErrIncompleteEntry) {
		t.Fatalf("error = %v, want %v", err, audit.ErrIncompleteEntry)
	}
}
