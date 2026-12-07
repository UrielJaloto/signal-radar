package tenant

import (
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	RoleOwner  = "owner"
	RoleEditor = "editor"
	RoleViewer = "viewer"
)

const (
	PermissionReadWatches   = "watches:read"
	PermissionWriteWatches  = "watches:write"
	PermissionReadSignals   = "signals:read"
	PermissionReadAlerts    = "alerts:read"
	PermissionWriteAlerts   = "alerts:write"
	PermissionManageMembers = "members:manage"
	PermissionManageAPIKeys = "api-keys:manage"
	PermissionReadAudit     = "audit:read"
	PermissionManageTargets = "targets:manage"
)

const maximumTenantNameLength = 80

var (
	ErrInvalidTenantID   = errors.New("invalid tenant id")
	ErrInvalidTenantName = errors.New("invalid tenant name")
	ErrInvalidRole       = errors.New("invalid role")
)

var rolePermissions = map[string][]string{
	RoleOwner: {
		PermissionReadWatches, PermissionWriteWatches, PermissionReadSignals, PermissionReadAlerts,
		PermissionWriteAlerts, PermissionManageMembers, PermissionManageAPIKeys, PermissionReadAudit, PermissionManageTargets,
	},
	RoleEditor: {
		PermissionReadWatches, PermissionWriteWatches, PermissionReadSignals, PermissionReadAlerts, PermissionWriteAlerts,
	},
	RoleViewer: {PermissionReadWatches, PermissionReadSignals, PermissionReadAlerts},
}

type Tenant struct {
	id        string
	name      string
	createdAt time.Time
}

type TenantSnapshot struct {
	ID        string
	Name      string
	CreatedAt time.Time
}

func NewTenant(id, name string, createdAt time.Time) (Tenant, error) {
	if id == "" {
		return Tenant{}, ErrInvalidTenantID
	}
	trimmedName := strings.TrimSpace(name)
	if !isLengthBetween(trimmedName, 1, maximumTenantNameLength) {
		return Tenant{}, ErrInvalidTenantName
	}
	return Tenant{id: id, name: trimmedName, createdAt: createdAt}, nil
}

func RestoreTenant(snapshot TenantSnapshot) (Tenant, error) {
	return NewTenant(snapshot.ID, snapshot.Name, snapshot.CreatedAt)
}

func (t Tenant) ID() string {
	return t.id
}

func (t Tenant) Name() string {
	return t.name
}

func (t Tenant) CreatedAt() time.Time {
	return t.createdAt
}

func ValidateRole(role string) error {
	if _, isKnown := rolePermissions[role]; !isKnown {
		return ErrInvalidRole
	}
	return nil
}

func IsRoleAllowed(role, permission string) bool {
	return slices.Contains(rolePermissions[role], permission)
}

func isLengthBetween(text string, minimum, maximum int) bool {
	length := utf8.RuneCountInString(text)
	return length >= minimum && length <= maximum
}
