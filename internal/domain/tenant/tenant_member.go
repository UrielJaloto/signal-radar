package tenant

import (
	"errors"
	"strings"
)

const (
	MemberActive  = "active"
	MemberInvited = "invited"
)

const maximumEmailLength = 254

var (
	ErrInvalidEmail         = errors.New("invalid email")
	ErrIncompleteMember     = errors.New("incomplete member")
	ErrInvalidMemberStatus  = errors.New("invalid member status")
	ErrInvitationNotPending = errors.New("invitation not pending")
	ErrDuplicateMember      = errors.New("duplicate member")
)

type Member struct {
	tenantID string
	userID   string
	email    string
	role     string
	status   string
}

type MemberSnapshot struct {
	TenantID string
	UserID   string
	Email    string
	Role     string
	Status   string
}

func NewOwner(tenantID, userID, email string) (Member, error) {
	return RestoreMember(MemberSnapshot{TenantID: tenantID, UserID: userID, Email: email, Role: RoleOwner, Status: MemberActive})
}

func NewInvitation(tenantID, email, role string) (Member, error) {
	if role == RoleOwner {
		return Member{}, ErrInvalidRole
	}
	return RestoreMember(MemberSnapshot{TenantID: tenantID, Email: email, Role: role, Status: MemberInvited})
}

func RestoreMember(snapshot MemberSnapshot) (Member, error) {
	email, err := normalizeEmail(snapshot.Email)
	if err != nil {
		return Member{}, err
	}
	if err := ValidateRole(snapshot.Role); err != nil {
		return Member{}, err
	}
	if err := validateMembership(snapshot); err != nil {
		return Member{}, err
	}
	return Member{
		tenantID: snapshot.TenantID, userID: snapshot.UserID, email: email,
		role: snapshot.Role, status: snapshot.Status,
	}, nil
}

func validateMembership(snapshot MemberSnapshot) error {
	if snapshot.TenantID == "" {
		return ErrIncompleteMember
	}
	switch snapshot.Status {
	case MemberActive:
		if snapshot.UserID == "" {
			return ErrIncompleteMember
		}
		return nil
	case MemberInvited:
		return nil
	default:
		return ErrInvalidMemberStatus
	}
}

func normalizeEmail(email string) (string, error) {
	if len(email) > maximumEmailLength || strings.Count(email, "@") != 1 {
		return "", ErrInvalidEmail
	}
	local, domain, _ := strings.Cut(email, "@")
	if local == "" || domain == "" {
		return "", ErrInvalidEmail
	}
	return strings.ToLower(email), nil
}

func (m *Member) JoinTenant(userID string) error {
	if m.status != MemberInvited {
		return ErrInvitationNotPending
	}
	if userID == "" {
		return ErrIncompleteMember
	}
	m.userID = userID
	m.status = MemberActive
	return nil
}

func (m *Member) ChangeRole(role string) error {
	if err := ValidateRole(role); err != nil {
		return err
	}
	m.role = role
	return nil
}

func (m Member) IsActive() bool {
	return m.status == MemberActive
}

func (m Member) TenantID() string {
	return m.tenantID
}

func (m Member) UserID() string {
	return m.userID
}

func (m Member) Email() string {
	return m.email
}

func (m Member) Role() string {
	return m.role
}

func (m Member) Status() string {
	return m.status
}
