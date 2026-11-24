package membership

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

func (s *Service) ResolveMember(ctx context.Context, input ResolveMemberInput) (ResolvedMember, error) {
	resolved, err := s.FindActiveMember(ctx, FindMemberInput{UserID: input.UserID})
	if !errors.Is(err, ErrMemberNotFound) {
		return resolved, err
	}
	if !input.IsEmailVerified {
		return ResolvedMember{}, ErrEmailNotVerified
	}
	invitation, isInvited, err := s.members.FindInvitationByEmail(ctx, strings.ToLower(input.Email))
	if err != nil {
		return ResolvedMember{}, fmt.Errorf("finding invitation: %w", err)
	}
	if isInvited {
		return s.joinInvitedTenant(ctx, invitation, input)
	}
	return s.createWorkspace(ctx, input)
}

func (s *Service) joinInvitedTenant(ctx context.Context, invitation tenant.Member, input ResolveMemberInput) (ResolvedMember, error) {
	err := s.transaction.Run(ctx, invitation.TenantID(), func(ctx context.Context) error {
		if err := invitation.JoinTenant(input.UserID); err != nil {
			return err
		}
		if err := s.members.SaveMember(ctx, invitation); err != nil {
			return fmt.Errorf("saving member: %w", err)
		}
		return s.recordEntry(ctx, input.buildAuditEntry(audit.ActionMemberJoined, invitation.TenantID()))
	})
	if err != nil {
		return ResolvedMember{}, fmt.Errorf("joining invited tenant: %w", err)
	}
	return toResolvedMember(invitation), nil
}

func (s *Service) createWorkspace(ctx context.Context, input ResolveMemberInput) (ResolvedMember, error) {
	created, err := tenant.NewTenant(s.stamper.GenerateID(), buildWorkspaceName(input.Email), s.stamper.Now())
	if err != nil {
		return ResolvedMember{}, err
	}
	owner, err := tenant.NewOwner(created.ID(), input.UserID, input.Email)
	if err != nil {
		return ResolvedMember{}, err
	}
	entry, err := s.buildEntry(input.buildAuditEntry(audit.ActionTenantCreated, created.ID()))
	if err != nil {
		return ResolvedMember{}, err
	}
	err = s.tenants.CreateTenant(ctx, created, owner, entry)
	if errors.Is(err, tenant.ErrDuplicateMember) {
		return s.FindActiveMember(ctx, FindMemberInput{UserID: input.UserID})
	}
	if err != nil {
		return ResolvedMember{}, fmt.Errorf("saving workspace: %w", err)
	}
	return toResolvedMember(owner), nil
}

func buildWorkspaceName(email string) string {
	localPart, _, _ := strings.Cut(strings.ToLower(email), "@")
	name := localPart + workspaceSuffix
	for utf8.RuneCountInString(name) > maximumWorkspaceLength {
		_, lastSize := utf8.DecodeLastRuneInString(localPart)
		localPart = localPart[:len(localPart)-lastSize]
		name = localPart + workspaceSuffix
	}
	return name
}
