package actor

import (
	"errors"
	"net/netip"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var clientAddress = netip.MustParseAddr("203.0.113.7")

func validUserInput() UserInput {
	return UserInput{TenantID: "t1", UserID: "u1", Email: "a@b.com", Role: tenant.RoleViewer, RequestID: "r1", ClientAddress: clientAddress}
}

func validKeyInput() KeyInput {
	return KeyInput{TenantID: "t1", APIKeyID: "k1", RequestID: "r1", Scopes: []string{apikey.ScopeReadSignals}, ClientAddress: clientAddress}
}

func TestNewUserActor_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *UserInput)
		err    error
	}{
		{name: "valid", change: func(*UserInput) {}},
		{name: "empty tenant", change: func(input *UserInput) { input.TenantID = "" }, err: ErrIncompleteActor},
		{name: "unknown role", change: func(input *UserInput) { input.Role = "admin" }, err: tenant.ErrInvalidRole},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validUserInput()
			testCase.change(&input)
			actor, err := NewUserActor(input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && !hasUserFields(actor, input) {
				t.Fatalf("actor = %+v", actor)
			}
		})
	}
}

func hasUserFields(actor Actor, input UserInput) bool {
	return actor.TenantID() == input.TenantID && actor.UserID() == input.UserID && actor.Email() == input.Email &&
		actor.Role() == input.Role && actor.RequestID() == input.RequestID && actor.ClientAddress() == input.ClientAddress &&
		!actor.IsAPIKey() && actor.APIKeyID() == ""
}

func TestNewKeyActor_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *KeyInput)
		err    error
	}{
		{name: "valid", change: func(*KeyInput) {}},
		{name: "empty request id", change: func(input *KeyInput) { input.RequestID = "" }, err: ErrIncompleteActor},
		{name: "unknown scope", change: func(input *KeyInput) { input.Scopes = []string{"x"} }, err: apikey.ErrUnknownScope},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validKeyInput()
			testCase.change(&input)
			actor, err := NewKeyActor(input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (!actor.IsAPIKey() || actor.APIKeyID() != "k1" || actor.TenantID() != "t1" || actor.ClientAddress() != clientAddress) {
				t.Fatalf("actor = %+v", actor)
			}
		})
	}
}

func userActor(t *testing.T, role string) Actor {
	t.Helper()
	input := validUserInput()
	input.Role = role
	actor, err := NewUserActor(input)
	if err != nil {
		t.Fatal(err)
	}
	return actor
}

func keyActor(t *testing.T, scopes ...string) Actor {
	t.Helper()
	input := validKeyInput()
	input.Scopes = scopes
	actor, err := NewKeyActor(input)
	if err != nil {
		t.Fatal(err)
	}
	return actor
}

func TestActor_IsAllowed_Matrix(t *testing.T) {
	permissions := []string{
		tenant.PermissionReadWatches, tenant.PermissionWriteWatches, tenant.PermissionReadSignals, tenant.PermissionReadAlerts,
		tenant.PermissionWriteAlerts, tenant.PermissionManageMembers, tenant.PermissionManageAPIKeys, tenant.PermissionReadAudit,
	}
	actors := []struct {
		name  string
		actor Actor
		want  []bool
	}{
		{name: "viewer", actor: userActor(t, tenant.RoleViewer), want: []bool{true, false, true, true, false, false, false, false}},
		{name: "editor", actor: userActor(t, tenant.RoleEditor), want: []bool{true, true, true, true, true, false, false, false}},
		{name: "owner", actor: userActor(t, tenant.RoleOwner), want: []bool{true, true, true, true, true, true, true, true}},
		{name: "key reading signals", actor: keyActor(t, apikey.ScopeReadSignals), want: []bool{false, false, true, false, false, false, false, false}},
		{name: "key with every scope", actor: keyActor(t, apikey.ScopeReadWatches, apikey.ScopeWriteWatches, apikey.ScopeReadSignals,
			apikey.ScopeReadAlerts, apikey.ScopeWriteAlerts), want: []bool{true, true, true, true, true, false, false, false}},
	}
	for _, row := range actors {
		for index, permission := range permissions {
			if got := row.actor.IsAllowed(permission); got != row.want[index] {
				t.Errorf("%s IsAllowed(%s) = %v, want %v", row.name, permission, got, row.want[index])
			}
		}
	}
}

func TestActor_FormatActorID_Cases(t *testing.T) {
	if got := userActor(t, tenant.RoleViewer).FormatActorID(); got != "u1" {
		t.Fatalf("user actor id = %q", got)
	}
	if got := keyActor(t, apikey.ScopeReadSignals).FormatActorID(); got != "apikey:k1" {
		t.Fatalf("key actor id = %q", got)
	}
}
