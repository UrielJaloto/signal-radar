package actor

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

const keyActorPrefix = "apikey:"

var ErrIncompleteActor = errors.New("incomplete actor")

type Actor struct {
	tenantID      string
	userID        string
	email         string
	role          string
	apiKeyID      string
	requestID     string
	scopes        []string
	clientAddress netip.Addr
}

type UserInput struct {
	TenantID      string
	UserID        string
	Email         string
	Role          string
	RequestID     string
	ClientAddress netip.Addr
}

type KeyInput struct {
	TenantID      string
	APIKeyID      string
	RequestID     string
	Scopes        []string
	ClientAddress netip.Addr
}

func NewUserActor(input UserInput) (Actor, error) {
	if slices.Contains([]string{input.TenantID, input.UserID, input.RequestID}, "") {
		return Actor{}, ErrIncompleteActor
	}
	if err := tenant.ValidateRole(input.Role); err != nil {
		return Actor{}, fmt.Errorf("building user actor: %w", err)
	}
	return Actor{
		tenantID: input.TenantID, userID: input.UserID, email: input.Email, role: input.Role,
		requestID: input.RequestID, clientAddress: input.ClientAddress,
	}, nil
}

func NewKeyActor(input KeyInput) (Actor, error) {
	if slices.Contains([]string{input.TenantID, input.APIKeyID, input.RequestID}, "") {
		return Actor{}, ErrIncompleteActor
	}
	scopes, err := apikey.ValidateScopes(input.Scopes)
	if err != nil {
		return Actor{}, fmt.Errorf("building key actor: %w", err)
	}
	return Actor{
		tenantID: input.TenantID, apiKeyID: input.APIKeyID, requestID: input.RequestID,
		scopes: scopes, clientAddress: input.ClientAddress,
	}, nil
}

func (a Actor) IsAllowed(permission string) bool {
	if !a.IsAPIKey() {
		return tenant.IsRoleAllowed(a.role, permission)
	}
	scope, isFound := apikey.ScopeForPermission(permission)
	return isFound && slices.Contains(a.scopes, scope)
}

func (a Actor) ActorID() string {
	if a.IsAPIKey() {
		return keyActorPrefix + a.apiKeyID
	}
	return a.userID
}

func (a Actor) IsAPIKey() bool {
	return a.apiKeyID != ""
}

func (a Actor) TenantID() string {
	return a.tenantID
}

func (a Actor) UserID() string {
	return a.userID
}

func (a Actor) Email() string {
	return a.email
}

func (a Actor) Role() string {
	return a.role
}

func (a Actor) APIKeyID() string {
	return a.apiKeyID
}

func (a Actor) RequestID() string {
	return a.requestID
}

func (a Actor) ClientAddress() netip.Addr {
	return a.clientAddress
}
