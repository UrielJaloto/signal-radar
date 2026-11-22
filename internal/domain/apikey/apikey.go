package apikey

import (
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

const (
	ScopeReadWatches  = "watches:read"
	ScopeWriteWatches = "watches:write"
	ScopeReadSignals  = "signals:read"
	ScopeReadAlerts   = "alerts:read"
	ScopeWriteAlerts  = "alerts:write"
)

const (
	TokenPrefix = "rk_"

	tokenSecretLength    = 43
	maximumKeyNameLength = 60
	hashLength           = 32
	useRecordingInterval = time.Minute
	base64URLAlphabet    = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)

var (
	ErrNoScope        = errors.New("no api key scope")
	ErrUnknownScope   = errors.New("unknown api key scope")
	ErrMalformedToken = errors.New("malformed api key token")
	ErrIncompleteKey  = errors.New("incomplete api key")
	ErrInvalidKeyName = errors.New("invalid api key name")
	ErrInvalidHash    = errors.New("invalid api key hash")
	ErrAlreadyRevoked = errors.New("api key already revoked")
)

var knownScopes = []string{ScopeReadWatches, ScopeWriteWatches, ScopeReadSignals, ScopeReadAlerts, ScopeWriteAlerts}

var permissionToScopes = map[string]string{
	tenant.PermissionReadWatches:  ScopeReadWatches,
	tenant.PermissionWriteWatches: ScopeWriteWatches,
	tenant.PermissionReadSignals:  ScopeReadSignals,
	tenant.PermissionReadAlerts:   ScopeReadAlerts,
	tenant.PermissionWriteAlerts:  ScopeWriteAlerts,
}

type APIKey struct {
	id         string
	tenantID   string
	name       string
	hash       []byte
	scopes     []string
	createdAt  time.Time
	lastUsedAt time.Time
	revokedAt  time.Time
}

type KeyInput struct {
	ID        string
	TenantID  string
	Name      string
	Hash      []byte
	Scopes    []string
	CreatedAt time.Time
}

type KeySnapshot struct {
	KeyInput
	LastUsedAt time.Time
	RevokedAt  time.Time
}

func NewAPIKey(input KeyInput) (APIKey, error) {
	return RestoreAPIKey(KeySnapshot{KeyInput: input})
}

func RestoreAPIKey(snapshot KeySnapshot) (APIKey, error) {
	if snapshot.ID == "" || snapshot.TenantID == "" {
		return APIKey{}, ErrIncompleteKey
	}
	if !isNameLengthValid(snapshot.Name) {
		return APIKey{}, ErrInvalidKeyName
	}
	if len(snapshot.Hash) != hashLength {
		return APIKey{}, ErrInvalidHash
	}
	scopes, err := ValidateScopes(snapshot.Scopes)
	if err != nil {
		return APIKey{}, err
	}
	return APIKey{
		id: snapshot.ID, tenantID: snapshot.TenantID, name: snapshot.Name, hash: slices.Clone(snapshot.Hash),
		scopes: scopes, createdAt: snapshot.CreatedAt, lastUsedAt: snapshot.LastUsedAt, revokedAt: snapshot.RevokedAt,
	}, nil
}

func ValidateScopes(scopes []string) ([]string, error) {
	if len(scopes) == 0 {
		return nil, ErrNoScope
	}
	for _, scope := range scopes {
		if !slices.Contains(knownScopes, scope) {
			return nil, ErrUnknownScope
		}
	}
	sorted := slices.Clone(scopes)
	slices.Sort(sorted)
	return slices.Compact(sorted), nil
}

func FindScope(permission string) (string, bool) {
	scope, isFound := permissionToScopes[permission]
	return scope, isFound
}

func ValidateTokenFormat(token string) error {
	secret, hasPrefix := strings.CutPrefix(token, TokenPrefix)
	if !hasPrefix || len(secret) != tokenSecretLength || !isBase64URL(secret) {
		return ErrMalformedToken
	}
	return nil
}

func (k *APIKey) Revoke(at time.Time) error {
	if k.IsRevoked() {
		return ErrAlreadyRevoked
	}
	k.revokedAt = at
	return nil
}

func (k *APIKey) RecordUse(at time.Time) bool {
	if !k.lastUsedAt.IsZero() && at.Sub(k.lastUsedAt) < useRecordingInterval {
		return false
	}
	k.lastUsedAt = at
	return true
}

func (k APIKey) IsRevoked() bool {
	return !k.revokedAt.IsZero()
}

func (k APIKey) HasScope(scope string) bool {
	return slices.Contains(k.scopes, scope)
}

func (k APIKey) ID() string {
	return k.id
}

func (k APIKey) TenantID() string {
	return k.tenantID
}

func (k APIKey) Name() string {
	return k.name
}

func (k APIKey) Hash() []byte {
	return slices.Clone(k.hash)
}

func (k APIKey) Scopes() []string {
	return slices.Clone(k.scopes)
}

func (k APIKey) CreatedAt() time.Time {
	return k.createdAt
}

func (k APIKey) LastUsedAt() time.Time {
	return k.lastUsedAt
}

func (k APIKey) RevokedAt() time.Time {
	return k.revokedAt
}

func isNameLengthValid(name string) bool {
	length := utf8.RuneCountInString(name)
	return length >= 1 && length <= maximumKeyNameLength
}

func isBase64URL(text string) bool {
	return strings.Trim(text, base64URLAlphabet) == ""
}
