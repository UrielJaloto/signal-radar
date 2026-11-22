package membership

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

const (
	workspaceSuffix        = "'s workspace"
	maximumWorkspaceLength = 80
	minimumOwners          = 1
)

var (
	ErrForbidden        = errors.New("forbidden")
	ErrMemberNotFound   = errors.New("member not found")
	ErrMemberExists     = errors.New("member already exists")
	ErrLastOwner        = errors.New("last owner cannot be changed")
	ErrEmailNotVerified = errors.New("email not verified")
)

type TenantRepository interface {
	CreateTenant(ctx context.Context, created tenant.Tenant, owner tenant.Member, entry audit.Entry) error
}

type MemberRepository interface {
	SaveMember(ctx context.Context, member tenant.Member) error
	FindMemberByUser(ctx context.Context, userID string) (tenant.Member, bool, error)
	FindInvitationByEmail(ctx context.Context, email string) (tenant.Member, bool, error)
	FindMemberByEmail(ctx context.Context, tenantID, email string) (tenant.Member, bool, error)
	CountOwners(ctx context.Context, tenantID string) (int, error)
	ListMembers(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]tenant.Member, page.Cursor, error)
	DeleteMember(ctx context.Context, tenantID, email string) error
}

type AuditRecorder interface {
	RecordEntry(ctx context.Context, entry audit.Entry) error
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
	LockTenant(ctx context.Context) error
}

type Stamper interface {
	GenerateID() string
	Now() time.Time
}

type Service struct {
	tenants     TenantRepository
	members     MemberRepository
	auditor     AuditRecorder
	transaction Transaction
	stamper     Stamper
}

func NewService(tenants TenantRepository, members MemberRepository, auditor AuditRecorder, transaction Transaction, stamper Stamper) *Service {
	return &Service{tenants: tenants, members: members, auditor: auditor, transaction: transaction, stamper: stamper}
}

func (s *Service) FindActiveMember(ctx context.Context, input FindMemberInput) (ResolvedMember, error) {
	if err := ctx.Err(); err != nil {
		return ResolvedMember{}, err
	}
	member, isFound, err := s.members.FindMemberByUser(ctx, input.UserID)
	if err != nil {
		return ResolvedMember{}, fmt.Errorf("finding member: %w", err)
	}
	if !isFound || !member.IsActive() {
		return ResolvedMember{}, ErrMemberNotFound
	}
	return toResolvedMember(member), nil
}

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
		return s.recordEntry(ctx, entryOf(audit.ActionMemberJoined, invitation.TenantID(), input.UserID, input))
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
	entry, err := s.buildEntry(entryOf(audit.ActionTenantCreated, created.ID(), input.UserID, input))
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

func (s *Service) InviteMember(ctx context.Context, requester actor.Actor, input InviteInput) (MemberOutput, error) {
	if err := s.authorize(ctx, requester); err != nil {
		return MemberOutput{}, err
	}
	invitation, err := tenant.NewInvitation(requester.TenantID(), input.Email, input.Role)
	if err != nil {
		return MemberOutput{}, err
	}
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		if err := s.ensureEmailIsFree(ctx, requester.TenantID(), invitation.Email()); err != nil {
			return err
		}
		if err := s.members.SaveMember(ctx, invitation); err != nil {
			return fmt.Errorf("saving invitation: %w", err)
		}
		return s.recordActorEntry(ctx, requester, audit.ActionMemberInvited, invitation.Email())
	})
	if err != nil {
		return MemberOutput{}, fmt.Errorf("inviting member: %w", err)
	}
	return toMemberOutput(invitation), nil
}

func (s *Service) ensureEmailIsFree(ctx context.Context, tenantID, email string) error {
	_, isFound, err := s.members.FindMemberByEmail(ctx, tenantID, email)
	if err != nil {
		return fmt.Errorf("finding member: %w", err)
	}
	if isFound {
		return ErrMemberExists
	}
	return nil
}

func (s *Service) ChangeMemberRole(ctx context.Context, requester actor.Actor, input ChangeRoleInput) (MemberOutput, error) {
	if err := s.authorize(ctx, requester); err != nil {
		return MemberOutput{}, err
	}
	var changed tenant.Member
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		member, err := s.findOwnedMember(ctx, requester.TenantID(), input.Email)
		if err != nil {
			return err
		}
		if err := s.protectLastOwner(ctx, member, input.Role); err != nil {
			return err
		}
		if err := member.ChangeRole(input.Role); err != nil {
			return err
		}
		if err := s.members.SaveMember(ctx, member); err != nil {
			return fmt.Errorf("saving member: %w", err)
		}
		changed = member
		return s.recordActorEntry(ctx, requester, audit.ActionMemberRoleChanged, member.Email())
	})
	if err != nil {
		return MemberOutput{}, fmt.Errorf("changing member role: %w", err)
	}
	return toMemberOutput(changed), nil
}

func (s *Service) RemoveMember(ctx context.Context, requester actor.Actor, email string) error {
	if err := s.authorize(ctx, requester); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		member, err := s.findOwnedMember(ctx, requester.TenantID(), email)
		if err != nil {
			return err
		}
		if err := s.protectLastOwner(ctx, member, ""); err != nil {
			return err
		}
		if err := s.members.DeleteMember(ctx, requester.TenantID(), member.Email()); err != nil {
			return fmt.Errorf("deleting member: %w", err)
		}
		return s.recordActorEntry(ctx, requester, audit.ActionMemberRemoved, member.Email())
	})
	if err != nil {
		return fmt.Errorf("removing member: %w", err)
	}
	return nil
}

func (s *Service) findOwnedMember(ctx context.Context, tenantID, email string) (tenant.Member, error) {
	if err := s.transaction.LockTenant(ctx); err != nil {
		return tenant.Member{}, fmt.Errorf("locking tenant: %w", err)
	}
	member, isFound, err := s.members.FindMemberByEmail(ctx, tenantID, strings.ToLower(email))
	if err != nil {
		return tenant.Member{}, fmt.Errorf("finding member: %w", err)
	}
	if !isFound {
		return tenant.Member{}, ErrMemberNotFound
	}
	return member, nil
}

func (s *Service) protectLastOwner(ctx context.Context, member tenant.Member, nextRole string) error {
	if member.Role() != tenant.RoleOwner || nextRole == tenant.RoleOwner {
		return nil
	}
	owners, err := s.members.CountOwners(ctx, member.TenantID())
	if err != nil {
		return fmt.Errorf("counting owners: %w", err)
	}
	if owners <= minimumOwners {
		return ErrLastOwner
	}
	return nil
}

func (s *Service) ListMembers(ctx context.Context, requester actor.Actor, input PageInput) (MemberPage, error) {
	if err := s.authorize(ctx, requester); err != nil {
		return MemberPage{}, err
	}
	cursor, limit, err := parsePage(input)
	if err != nil {
		return MemberPage{}, err
	}
	var members []tenant.Member
	var next page.Cursor
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		members, next, err = s.members.ListMembers(ctx, requester.TenantID(), cursor, limit)
		return err
	})
	if err != nil {
		return MemberPage{}, fmt.Errorf("listing members: %w", err)
	}
	return toMemberPage(members, next), nil
}

func parsePage(input PageInput) (page.Cursor, page.Limit, error) {
	limit, err := page.NewLimit(input.Limit)
	if err != nil {
		return page.Cursor{}, 0, err
	}
	cursor, err := page.ParseCursor(input.Cursor)
	if err != nil {
		return page.Cursor{}, 0, err
	}
	return cursor, limit, nil
}

func (s *Service) authorize(ctx context.Context, requester actor.Actor) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !requester.IsAllowed(tenant.PermissionManageMembers) {
		return ErrForbidden
	}
	return nil
}

func (s *Service) recordActorEntry(ctx context.Context, requester actor.Actor, action, resourceID string) error {
	return s.recordEntry(ctx, audit.EntryInput{
		TenantID: requester.TenantID(), ActorID: requester.FormatActorID(), Action: action, ResourceID: resourceID,
		RequestID: requester.RequestID(), ClientAddress: requester.ClientAddress(),
	})
}

func (s *Service) recordEntry(ctx context.Context, input audit.EntryInput) error {
	entry, err := s.buildEntry(input)
	if err != nil {
		return err
	}
	if err := s.auditor.RecordEntry(ctx, entry); err != nil {
		return fmt.Errorf("recording audit entry: %w", err)
	}
	return nil
}

func (s *Service) buildEntry(input audit.EntryInput) (audit.Entry, error) {
	input.ID = s.stamper.GenerateID()
	input.OccurredAt = s.stamper.Now()
	return audit.NewEntry(input)
}

func entryOf(action, tenantID, userID string, input ResolveMemberInput) audit.EntryInput {
	return audit.EntryInput{
		TenantID: tenantID, ActorID: userID, Action: action, ResourceID: userID,
		RequestID: input.RequestID, ClientAddress: input.ClientAddress,
	}
}
