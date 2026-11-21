package audit

import (
	"errors"
	"net/netip"
	"slices"
	"time"
)

const (
	ActionWatchCreated      = "watch.created"
	ActionWatchUpdated      = "watch.updated"
	ActionWatchDeleted      = "watch.deleted"
	ActionAlertRuleCreated  = "alert_rule.created"
	ActionAlertRuleUpdated  = "alert_rule.updated"
	ActionAlertRuleDeleted  = "alert_rule.deleted"
	ActionAlertRuleDisabled = "alert_rule.disabled"
	ActionAPIKeyCreated     = "api_key.created"
	ActionAPIKeyRevoked     = "api_key.revoked"
	ActionMemberInvited     = "member.invited"
	ActionMemberRoleChanged = "member.role_changed"
	ActionMemberRemoved     = "member.removed"
	ActionMemberJoined      = "member.joined"
	ActionTenantCreated     = "tenant.created"
)

var (
	ErrUnknownAction   = errors.New("unknown audit action")
	ErrIncompleteEntry = errors.New("incomplete audit entry")
)

var knownActions = []string{
	ActionWatchCreated, ActionWatchUpdated, ActionWatchDeleted,
	ActionAlertRuleCreated, ActionAlertRuleUpdated, ActionAlertRuleDeleted, ActionAlertRuleDisabled,
	ActionAPIKeyCreated, ActionAPIKeyRevoked,
	ActionMemberInvited, ActionMemberRoleChanged, ActionMemberRemoved, ActionMemberJoined,
	ActionTenantCreated,
}

type Entry struct {
	id            string
	tenantID      string
	actorID       string
	action        string
	resourceID    string
	requestID     string
	clientAddress netip.Addr
	occurredAt    time.Time
}

type EntryInput struct {
	ID            string
	TenantID      string
	ActorID       string
	Action        string
	ResourceID    string
	RequestID     string
	ClientAddress netip.Addr
	OccurredAt    time.Time
}

func NewEntry(input EntryInput) (Entry, error) {
	if !slices.Contains(knownActions, input.Action) {
		return Entry{}, ErrUnknownAction
	}
	if input.TenantID == "" || input.ActorID == "" || input.RequestID == "" {
		return Entry{}, ErrIncompleteEntry
	}
	return Entry{
		id: input.ID, tenantID: input.TenantID, actorID: input.ActorID, action: input.Action,
		resourceID: input.ResourceID, requestID: input.RequestID, clientAddress: input.ClientAddress,
		occurredAt: input.OccurredAt,
	}, nil
}

func (e Entry) ID() string {
	return e.id
}

func (e Entry) TenantID() string {
	return e.tenantID
}

func (e Entry) ActorID() string {
	return e.actorID
}

func (e Entry) Action() string {
	return e.action
}

func (e Entry) ResourceID() string {
	return e.resourceID
}

func (e Entry) RequestID() string {
	return e.requestID
}

func (e Entry) ClientAddress() netip.Addr {
	return e.clientAddress
}

func (e Entry) OccurredAt() time.Time {
	return e.occurredAt
}
