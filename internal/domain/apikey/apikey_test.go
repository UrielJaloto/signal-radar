package apikey

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var createdAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func validInput() KeyInput {
	return KeyInput{
		ID: "k1", TenantID: "t1", Name: "deploy bot", Hash: bytes.Repeat([]byte{7}, 32),
		Scopes: []string{ScopeReadSignals}, CreatedAt: createdAt,
	}
}

func TestValidateScopes_Cases(t *testing.T) {
	cases := []struct {
		name   string
		scopes []string
		want   []string
		err    error
	}{
		{name: "sorted unique", scopes: []string{"signals:read", "watches:read", "signals:read"}, want: []string{"signals:read", "watches:read"}},
		{name: "empty", scopes: []string{}, err: ErrNoScope},
		{name: "unknown", scopes: []string{"admin"}, err: ErrUnknownScope},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			scopes, err := ValidateScopes(testCase.scopes)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if !slices.Equal(scopes, testCase.want) {
				t.Fatalf("scopes = %v, want %v", scopes, testCase.want)
			}
		})
	}
}

func TestValidateTokenFormat_Cases(t *testing.T) {
	secret := strings.Repeat("aZ0-_", 8) + "abc"
	cases := []struct {
		name  string
		token string
		err   error
	}{
		{name: "valid", token: "rk_" + secret},
		{name: "42 characters", token: "rk_" + secret[:42], err: ErrMalformedToken},
		{name: "wrong prefix", token: "xx_" + secret, err: ErrMalformedToken},
		{name: "invalid character", token: "rk_" + secret[:42] + "!", err: ErrMalformedToken},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := ValidateTokenFormat(testCase.token); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func TestNewAPIKey_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *KeyInput)
		err    error
	}{
		{name: "empty id", change: func(input *KeyInput) { input.ID = "" }, err: ErrIncompleteKey},
		{name: "empty tenant", change: func(input *KeyInput) { input.TenantID = "" }, err: ErrIncompleteKey},
		{name: "empty name", change: func(input *KeyInput) { input.Name = "" }, err: ErrInvalidKeyName},
		{name: "61 runes", change: func(input *KeyInput) { input.Name = strings.Repeat("é", 61) }, err: ErrInvalidKeyName},
		{name: "hash 31 bytes", change: func(input *KeyInput) { input.Hash = make([]byte, 31) }, err: ErrInvalidHash},
		{name: "no scope", change: func(input *KeyInput) { input.Scopes = nil }, err: ErrNoScope},
		{name: "valid", change: func(*KeyInput) {}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validInput()
			testCase.change(&input)
			key, err := NewAPIKey(input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && !hasInputFields(key, input) {
				t.Fatalf("key = %+v, want fields of %+v", key, input)
			}
		})
	}
}

func hasInputFields(key APIKey, input KeyInput) bool {
	return key.ID() == input.ID && key.TenantID() == input.TenantID && key.Name() == input.Name &&
		bytes.Equal(key.Hash(), input.Hash) && slices.Equal(key.Scopes(), input.Scopes) &&
		key.CreatedAt().Equal(input.CreatedAt) && key.LastUsedAt().IsZero() && !key.IsRevoked()
}

func TestRestoreAPIKey_KeepsUsageAndRevocation(t *testing.T) {
	lastUsedAt := createdAt.Add(time.Hour)
	revokedAt := createdAt.Add(2 * time.Hour)
	key, err := RestoreAPIKey(KeySnapshot{KeyInput: validInput(), LastUsedAt: lastUsedAt, RevokedAt: revokedAt})
	if err != nil {
		t.Fatal(err)
	}
	if !key.LastUsedAt().Equal(lastUsedAt) || !key.RevokedAt().Equal(revokedAt) || !key.IsRevoked() {
		t.Fatalf("key = %+v", key)
	}
}

func TestAPIKey_Revoke_Cases(t *testing.T) {
	key, _ := NewAPIKey(validInput())
	revokedAt := createdAt.Add(time.Minute)
	if err := key.Revoke(revokedAt); err != nil {
		t.Fatal(err)
	}
	if !key.IsRevoked() || !key.RevokedAt().Equal(revokedAt) {
		t.Fatalf("key = %+v", key)
	}
	if err := key.Revoke(revokedAt.Add(time.Minute)); !errors.Is(err, ErrAlreadyRevoked) || !key.RevokedAt().Equal(revokedAt) {
		t.Fatalf("error = %v, revoked at %v", err, key.RevokedAt())
	}
}

func TestFindScope_Cases(t *testing.T) {
	cases := []struct {
		permission string
		want       string
		isFound    bool
	}{
		{tenant.PermissionReadWatches, ScopeReadWatches, true},
		{tenant.PermissionWriteWatches, ScopeWriteWatches, true},
		{tenant.PermissionReadSignals, ScopeReadSignals, true},
		{tenant.PermissionReadAlerts, ScopeReadAlerts, true},
		{tenant.PermissionWriteAlerts, ScopeWriteAlerts, true},
		{tenant.PermissionManageMembers, "", false},
		{tenant.PermissionManageAPIKeys, "", false},
		{tenant.PermissionReadAudit, "", false},
	}
	for _, testCase := range cases {
		t.Run(testCase.permission, func(t *testing.T) {
			scope, isFound := FindScope(testCase.permission)
			if scope != testCase.want || isFound != testCase.isFound {
				t.Fatalf("FindScope = %q %v, want %q %v", scope, isFound, testCase.want, testCase.isFound)
			}
		})
	}
}

func TestAPIKey_HasScope_Cases(t *testing.T) {
	key, _ := NewAPIKey(validInput())
	if !key.HasScope(ScopeReadSignals) {
		t.Fatal("key lacks signals:read")
	}
	if key.HasScope(ScopeWriteAlerts) {
		t.Fatal("key has alerts:write")
	}
}

func TestAPIKey_AccessorsReturnCopies(t *testing.T) {
	key, _ := NewAPIKey(validInput())
	key.Hash()[0] = 0
	key.Scopes()[0] = ScopeWriteAlerts
	if key.Hash()[0] != 7 || !key.HasScope(ScopeReadSignals) {
		t.Fatalf("key changed through an accessor: %+v", key)
	}
}

func TestAPIKey_RecordUse_Throttle(t *testing.T) {
	key, _ := NewAPIKey(validInput())
	if !key.RecordUse(createdAt) || !key.LastUsedAt().Equal(createdAt) {
		t.Fatal("first use not recorded")
	}
	if key.RecordUse(createdAt.Add(30 * time.Second)) {
		t.Fatal("use recorded within a minute")
	}
	if !key.RecordUse(createdAt.Add(61*time.Second)) || !key.LastUsedAt().Equal(createdAt.Add(61*time.Second)) {
		t.Fatal("use after a minute not recorded")
	}
}
