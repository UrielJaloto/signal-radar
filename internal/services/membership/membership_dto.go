package membership

import (
	"net/netip"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

type FindMemberInput struct {
	UserID string
}

type ResolveMemberInput struct {
	UserID          string
	Email           string
	RequestID       string
	IsEmailVerified bool
	ClientAddress   netip.Addr
}

type ResolvedMember struct {
	TenantID string
	UserID   string
	Email    string
	Role     string
}

type InviteInput struct {
	Email string
	Role  string
}

type ChangeRoleInput struct {
	Email string
	Role  string
}

type PageInput struct {
	Cursor string
	Limit  int
}

type MemberOutput struct {
	TenantID string
	UserID   string
	Email    string
	Role     string
	Status   string
}

type MemberPage struct {
	Members    []MemberOutput
	NextCursor string
}

func toResolvedMember(member tenant.Member) ResolvedMember {
	return ResolvedMember{TenantID: member.TenantID(), UserID: member.UserID(), Email: member.Email(), Role: member.Role()}
}

func toMemberOutput(member tenant.Member) MemberOutput {
	return MemberOutput{
		TenantID: member.TenantID(), UserID: member.UserID(), Email: member.Email(),
		Role: member.Role(), Status: member.Status(),
	}
}

func toMemberPage(members []tenant.Member, next page.Cursor) MemberPage {
	outputs := make([]MemberOutput, 0, len(members))
	for _, member := range members {
		outputs = append(outputs, toMemberOutput(member))
	}
	return MemberPage{Members: outputs, NextCursor: next.EncodeNext()}
}

func (i ResolveMemberInput) buildAuditEntry(action, tenantID string) audit.EntryInput {
	return audit.EntryInput{
		TenantID: tenantID, ActorID: i.UserID, Action: action, ResourceID: i.UserID,
		RequestID: i.RequestID, ClientAddress: i.ClientAddress,
	}
}
