package access

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var (
	now           = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clientAddress = netip.MustParseAddr("203.0.113.7")
	errStore      = errors.New("store failed")
	validToken    = apikey.TokenPrefix + strings.Repeat("aZ0-_", 8) + "abc"
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "database unavailable" }
func (unavailableError) Unavailable() bool { return true }

type accessStore struct {
	keys       map[string]apikey.APIKey
	entries    []audit.Entry
	writes     int
	runs       []string
	findError  error
	issueError error
	auditError error
	failures   map[string]error
	clock      time.Time
	idSequence int
}

func newAccessStore() *accessStore {
	return &accessStore{keys: map[string]apikey.APIKey{}, clock: now}
}

func (a *accessStore) SaveKey(_ context.Context, key apikey.APIKey) error {
	if err := a.failures["SaveKey"]; err != nil {
		return err
	}
	a.writes++
	a.keys[key.ID()] = key
	return nil
}

func (a *accessStore) FindKeyByHash(_ context.Context, hash []byte) (apikey.APIKey, bool, error) {
	if a.findError != nil {
		return apikey.APIKey{}, false, a.findError
	}
	for _, key := range a.keys {
		if bytes.Equal(key.Hash(), hash) {
			return key, true, nil
		}
	}
	return apikey.APIKey{}, false, nil
}

func (a *accessStore) FindKey(_ context.Context, tenantID, id string) (apikey.APIKey, bool, error) {
	if err := a.failures["FindKey"]; err != nil {
		return apikey.APIKey{}, false, err
	}
	key, isFound := a.keys[id]
	if !isFound || key.TenantID() != tenantID {
		return apikey.APIKey{}, false, nil
	}
	return key, true, nil
}

func (a *accessStore) ListKeys(_ context.Context, tenantID string, _ page.Cursor, _ page.Limit) ([]apikey.APIKey, page.Cursor, error) {
	if err := a.failures["ListKeys"]; err != nil {
		return nil, page.Cursor{}, err
	}
	listed := []apikey.APIKey{}
	for _, key := range a.keys {
		if key.TenantID() == tenantID {
			listed = append(listed, key)
		}
	}
	return listed, page.Cursor{}, nil
}

func (a *accessStore) UpdateKey(_ context.Context, key apikey.APIKey) error {
	if err := a.failures["UpdateKey"]; err != nil {
		return err
	}
	a.writes++
	a.keys[key.ID()] = key
	return nil
}

func (a *accessStore) RecordEntry(_ context.Context, entry audit.Entry) error {
	if a.auditError != nil {
		return a.auditError
	}
	a.entries = append(a.entries, entry)
	return nil
}

func (a *accessStore) ListEntries(_ context.Context, tenantID string, _ page.Cursor, _ page.Limit) ([]audit.Entry, page.Cursor, error) {
	if err := a.failures["ListEntries"]; err != nil {
		return nil, page.Cursor{}, err
	}
	listed := []audit.Entry{}
	for _, entry := range a.entries {
		if entry.TenantID() == tenantID {
			listed = append(listed, entry)
		}
	}
	return listed, page.Cursor{}, nil
}

func (a *accessStore) IssueToken() (string, []byte, error) {
	if a.issueError != nil {
		return "", nil, a.issueError
	}
	return validToken, a.HashToken(validToken), nil
}

func (a *accessStore) HashToken(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

func (a *accessStore) Run(ctx context.Context, tenantID string, work func(context.Context) error) error {
	a.runs = append(a.runs, tenantID)
	savedKeys := maps.Clone(a.keys)
	if err := work(ctx); err != nil {
		a.keys = savedKeys
		return err
	}
	return nil
}

func (a *accessStore) GenerateID() string {
	a.idSequence++
	return "id" + string(rune('0'+a.idSequence))
}

func (a *accessStore) Now() time.Time { return a.clock }

func newService(store *accessStore) *Service {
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

func storeKey(t *testing.T, store *accessStore, id, tenantID, token string) apikey.APIKey {
	t.Helper()
	key, err := apikey.NewAPIKey(apikey.KeyInput{
		ID: id, TenantID: tenantID, Name: "bot", Hash: store.HashToken(token), Scopes: []string{apikey.ScopeReadSignals}, CreatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	store.keys[id] = key
	return key
}

func TestService_IssueKey_Cases(t *testing.T) {
	store := newAccessStore()
	service := newService(store)
	owner := userActor(t, "t1", tenant.RoleOwner)
	issued, err := service.IssueKey(context.Background(), owner, IssueKeyInput{Name: "ci", Scopes: []string{apikey.ScopeReadSignals}})
	if err != nil || !strings.HasPrefix(issued.Token, apikey.TokenPrefix) || len(store.entries) != 1 || store.entries[0].Action() != audit.ActionAPIKeyCreated {
		t.Fatalf("issued = %+v, error = %v", issued, err)
	}
	if _, err := service.IssueKey(context.Background(), userActor(t, "t1", tenant.RoleEditor), IssueKeyInput{Name: "ci", Scopes: []string{apikey.ScopeReadSignals}}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	if _, err := service.IssueKey(context.Background(), owner, IssueKeyInput{Name: "ci", Scopes: []string{"admin"}}); !errors.Is(err, apikey.ErrUnknownScope) {
		t.Fatalf("error = %v, want %v", err, apikey.ErrUnknownScope)
	}
	if _, err := service.IssueKey(context.Background(), owner, IssueKeyInput{Name: "", Scopes: []string{apikey.ScopeReadSignals}}); !errors.Is(err, apikey.ErrInvalidKeyName) {
		t.Fatalf("error = %v, want %v", err, apikey.ErrInvalidKeyName)
	}
	store.issueError = errStore
	if _, err := service.IssueKey(context.Background(), owner, IssueKeyInput{Name: "ci", Scopes: []string{apikey.ScopeReadSignals}}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_IssueKey_AuditFailureRollsBack(t *testing.T) {
	store := newAccessStore()
	store.auditError = errStore
	_, err := newService(store).IssueKey(context.Background(), userActor(t, "t1", tenant.RoleOwner), IssueKeyInput{Name: "ci", Scopes: []string{apikey.ScopeReadSignals}})
	if !errors.Is(err, errStore) || len(store.keys) != 0 {
		t.Fatalf("error = %v, keys = %d", err, len(store.keys))
	}
}

func TestService_AuthenticateKey_Cases(t *testing.T) {
	store := newAccessStore()
	service := newService(store)
	storeKey(t, store, "k1", "t1", validToken)
	principal, err := service.AuthenticateKey(context.Background(), validToken)
	if err != nil || !reflect.DeepEqual(principal, KeyPrincipal{KeyID: "k1", TenantID: "t1", Scopes: []string{apikey.ScopeReadSignals}}) {
		t.Fatalf("principal = %+v, error = %v", principal, err)
	}
	store.findError = errStore
	if _, err := service.AuthenticateKey(context.Background(), "rk_short"); !errors.Is(err, apikey.ErrMalformedToken) {
		t.Fatalf("error = %v, want %v", err, apikey.ErrMalformedToken)
	}
	store.findError = nil
	unknown := apikey.TokenPrefix + strings.Repeat("b", 43)
	if _, err := service.AuthenticateKey(context.Background(), unknown); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidCredentials)
	}
	revoked := store.keys["k1"]
	_ = revoked.Revoke(now)
	store.keys["k1"] = revoked
	if _, err := service.AuthenticateKey(context.Background(), validToken); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidCredentials)
	}
	store.findError = unavailableError{}
	var unavailable interface{ Unavailable() bool }
	if _, err := service.AuthenticateKey(context.Background(), validToken); !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want an unavailable error", err)
	}
}

func TestService_AuthenticateKey_NoStateChange(t *testing.T) {
	store := newAccessStore()
	storeKey(t, store, "k1", "t1", validToken)
	if _, err := newService(store).AuthenticateKey(context.Background(), validToken); err != nil || store.writes != 0 || len(store.runs) != 0 {
		t.Fatalf("error = %v, writes = %d, runs = %d", err, store.writes, len(store.runs))
	}
}

func TestService_RecordKeyUse_Throttle(t *testing.T) {
	store := newAccessStore()
	service := newService(store)
	storeKey(t, store, "k1", "t1", validToken)
	input := KeyUseInput{TenantID: "t1", KeyID: "k1"}
	_ = service.RecordKeyUse(context.Background(), input)
	store.clock = now.Add(30 * time.Second)
	_ = service.RecordKeyUse(context.Background(), input)
	if store.writes != 1 || store.runs[0] != "t1" {
		t.Fatalf("writes = %d, runs = %v", store.writes, store.runs)
	}
	store.clock = now.Add(61 * time.Second)
	if err := service.RecordKeyUse(context.Background(), input); err != nil || store.writes != 2 {
		t.Fatalf("error = %v, writes = %d", err, store.writes)
	}
	if err := service.RecordKeyUse(context.Background(), KeyUseInput{TenantID: "t2", KeyID: "k1"}); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrKeyNotFound)
	}
}

func TestService_RevokeKey_Cases(t *testing.T) {
	store := newAccessStore()
	service := newService(store)
	storeKey(t, store, "k1", "t1", validToken)
	owner := userActor(t, "t1", tenant.RoleOwner)
	if err := service.RevokeKey(context.Background(), owner, "k1"); err != nil || !store.keys["k1"].IsRevoked() || store.entries[0].Action() != audit.ActionAPIKeyRevoked {
		t.Fatalf("error = %v", err)
	}
	if err := service.RevokeKey(context.Background(), userActor(t, "t2", tenant.RoleOwner), "k1"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrKeyNotFound)
	}
	if err := service.RevokeKey(context.Background(), owner, "k1"); !errors.Is(err, apikey.ErrAlreadyRevoked) {
		t.Fatalf("error = %v, want %v", err, apikey.ErrAlreadyRevoked)
	}
	if err := service.RevokeKey(context.Background(), userActor(t, "t1", tenant.RoleViewer), "k1"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
}

func TestService_ListKeys_NoHash(t *testing.T) {
	store := newAccessStore()
	storeKey(t, store, "k1", "t1", validToken)
	storeKey(t, store, "k2", "t1", apikey.TokenPrefix+strings.Repeat("c", 43))
	listed, err := newService(store).ListKeys(context.Background(), userActor(t, "t1", tenant.RoleOwner), PageInput{})
	if err != nil || len(listed.Keys) != 2 {
		t.Fatalf("page = %+v, error = %v", listed, err)
	}
	outputType := reflect.TypeFor[KeyOutput]()
	for index := range outputType.NumField() {
		if strings.Contains(strings.ToLower(outputType.Field(index).Name), "hash") {
			t.Fatalf("KeyOutput exposes %s", outputType.Field(index).Name)
		}
	}
	if _, err := newService(store).ListKeys(context.Background(), userActor(t, "t1", tenant.RoleOwner), PageInput{Limit: 101}); !errors.Is(err, page.ErrInvalidLimit) {
		t.Fatalf("error = %v, want %v", err, page.ErrInvalidLimit)
	}
	if _, err := newService(store).ListKeys(context.Background(), userActor(t, "t1", tenant.RoleEditor), PageInput{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
}

func TestService_ListAudit_Cases(t *testing.T) {
	store := newAccessStore()
	service := newService(store)
	owner := userActor(t, "t1", tenant.RoleOwner)
	_, _ = service.IssueKey(context.Background(), owner, IssueKeyInput{Name: "ci", Scopes: []string{apikey.ScopeReadSignals}})
	listed, err := service.ListAudit(context.Background(), owner, PageInput{})
	if err != nil || len(listed.Entries) != 1 || listed.Entries[0].ClientAddress != clientAddress.String() {
		t.Fatalf("page = %+v, error = %v", listed, err)
	}
	if _, err := service.ListAudit(context.Background(), userActor(t, "t1", tenant.RoleEditor), PageInput{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	if _, err := service.ListAudit(context.Background(), owner, PageInput{Cursor: "!!"}); !errors.Is(err, page.ErrInvalidCursor) {
		t.Fatalf("error = %v, want %v", err, page.ErrInvalidCursor)
	}
}

func TestFormatAddress_Missing(t *testing.T) {
	entry, _ := audit.NewEntry(audit.EntryInput{TenantID: "t1", ActorID: "u1", Action: audit.ActionWatchCreated, RequestID: "r1"})
	if formatAddress(entry) != "" {
		t.Fatal("missing address formatted")
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	store := newAccessStore()
	service := newService(store)
	owner := userActor(t, "t1", tenant.RoleOwner)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := []func() error{
		func() error { _, err := service.IssueKey(ctx, owner, IssueKeyInput{}); return err },
		func() error { return service.RevokeKey(ctx, owner, "k1") },
		func() error { _, err := service.ListKeys(ctx, owner, PageInput{}); return err },
		func() error { _, err := service.AuthenticateKey(ctx, validToken); return err },
		func() error { return service.RecordKeyUse(ctx, KeyUseInput{}) },
		func() error { _, err := service.ListAudit(ctx, owner, PageInput{}); return err },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
	if len(store.runs) != 0 {
		t.Fatalf("runs = %v", store.runs)
	}
}

func TestService_StoreFailures(t *testing.T) {
	owner := func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleOwner) }
	cases := []struct {
		method string
		call   func(t *testing.T, service *Service) error
	}{
		{method: "SaveKey", call: func(t *testing.T, service *Service) error {
			_, err := service.IssueKey(context.Background(), owner(t), IssueKeyInput{Name: "ci", Scopes: []string{apikey.ScopeReadSignals}})
			return err
		}},
		{method: "FindKey", call: func(t *testing.T, service *Service) error {
			return service.RevokeKey(context.Background(), owner(t), "k1")
		}},
		{method: "UpdateKey", call: func(t *testing.T, service *Service) error {
			return service.RevokeKey(context.Background(), owner(t), "k1")
		}},
		{method: "ListKeys", call: func(t *testing.T, service *Service) error {
			_, err := service.ListKeys(context.Background(), owner(t), PageInput{})
			return err
		}},
		{method: "ListEntries", call: func(t *testing.T, service *Service) error {
			_, err := service.ListAudit(context.Background(), owner(t), PageInput{})
			return err
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.method, func(t *testing.T) {
			store := newAccessStore()
			storeKey(t, store, "k1", "t1", "token")
			store.failures = map[string]error{testCase.method: errStore}
			if err := testCase.call(t, newService(store)); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_RecordEntry_RejectsIncompleteEntry(t *testing.T) {
	if err := newService(newAccessStore()).recordEntry(context.Background(), actor.Actor{}, audit.ActionAPIKeyCreated, "k1"); !errors.Is(err, audit.ErrIncompleteEntry) {
		t.Fatalf("error = %v, want %v", err, audit.ErrIncompleteEntry)
	}
}
