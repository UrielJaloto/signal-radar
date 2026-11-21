package tenant

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewTenant_Cases(t *testing.T) {
	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name     string
		id       string
		tenant   string
		wantName string
		err      error
	}{
		{name: "empty id", tenant: "Acme", err: ErrInvalidTenantID},
		{name: "empty name", id: "t1", tenant: "", err: ErrInvalidTenantName},
		{name: "blank name", id: "t1", tenant: "  ", err: ErrInvalidTenantName},
		{name: "80 runes", id: "t1", tenant: strings.Repeat("ã", 80), wantName: strings.Repeat("ã", 80)},
		{name: "81 runes", id: "t1", tenant: strings.Repeat("ã", 81), err: ErrInvalidTenantName},
		{name: "trimmed", id: "t1", tenant: " Acme ", wantName: "Acme"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			tenant, err := NewTenant(testCase.id, testCase.tenant, createdAt)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (tenant.Name() != testCase.wantName || tenant.ID() != testCase.id || !tenant.CreatedAt().Equal(createdAt)) {
				t.Fatalf("tenant = %+v", tenant)
			}
		})
	}
}

func TestRestoreTenant_RunsTheSameChecks(t *testing.T) {
	if _, err := RestoreTenant(TenantSnapshot{ID: "t1", Name: " "}); !errors.Is(err, ErrInvalidTenantName) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidTenantName)
	}
	tenant, err := RestoreTenant(TenantSnapshot{ID: "t1", Name: "Acme"})
	if err != nil || tenant.Name() != "Acme" {
		t.Fatalf("tenant = %+v, error = %v", tenant, err)
	}
}

func TestIsRoleAllowed_Matrix(t *testing.T) {
	cases := []struct {
		role       string
		permission string
		want       bool
	}{
		{RoleOwner, PermissionReadWatches, true},
		{RoleOwner, PermissionWriteWatches, true},
		{RoleOwner, PermissionReadSignals, true},
		{RoleOwner, PermissionReadAlerts, true},
		{RoleOwner, PermissionWriteAlerts, true},
		{RoleOwner, PermissionManageMembers, true},
		{RoleOwner, PermissionManageAPIKeys, true},
		{RoleOwner, PermissionReadAudit, true},
		{RoleEditor, PermissionReadWatches, true},
		{RoleEditor, PermissionWriteWatches, true},
		{RoleEditor, PermissionReadSignals, true},
		{RoleEditor, PermissionReadAlerts, true},
		{RoleEditor, PermissionWriteAlerts, true},
		{RoleEditor, PermissionManageMembers, false},
		{RoleEditor, PermissionManageAPIKeys, false},
		{RoleEditor, PermissionReadAudit, false},
		{RoleViewer, PermissionReadWatches, true},
		{RoleViewer, PermissionWriteWatches, false},
		{RoleViewer, PermissionReadSignals, true},
		{RoleViewer, PermissionReadAlerts, true},
		{RoleViewer, PermissionWriteAlerts, false},
		{RoleViewer, PermissionManageMembers, false},
		{RoleViewer, PermissionManageAPIKeys, false},
		{RoleViewer, PermissionReadAudit, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.role+" "+testCase.permission, func(t *testing.T) {
			if got := IsRoleAllowed(testCase.role, testCase.permission); got != testCase.want {
				t.Fatalf("IsRoleAllowed = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestValidateRole_Cases(t *testing.T) {
	cases := []struct {
		role string
		err  error
	}{
		{role: "owner"},
		{role: "editor"},
		{role: "viewer"},
		{role: "admin", err: ErrInvalidRole},
		{role: "", err: ErrInvalidRole},
	}
	for _, testCase := range cases {
		t.Run(testCase.role, func(t *testing.T) {
			if err := ValidateRole(testCase.role); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}
