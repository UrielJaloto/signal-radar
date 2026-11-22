package tenant

import (
	"errors"
	"strings"
	"testing"
)

func TestNewOwner_Cases(t *testing.T) {
	owner, err := NewOwner("t1", "u1", "Owner@Acme.com")
	if err != nil {
		t.Fatal(err)
	}
	if owner.Role() != RoleOwner || !owner.IsActive() || owner.Email() != "owner@acme.com" || owner.UserID() != "u1" || owner.TenantID() != "t1" {
		t.Fatalf("owner = %+v", owner)
	}
	if _, err := NewOwner("t1", "", "owner@acme.com"); !errors.Is(err, ErrIncompleteMember) {
		t.Fatalf("error = %v, want %v", err, ErrIncompleteMember)
	}
}

func TestNewInvitation_Cases(t *testing.T) {
	cases := []struct {
		name      string
		tenantID  string
		email     string
		role      string
		wantEmail string
		err       error
	}{
		{name: "valid", tenantID: "t1", email: "A@B.com", role: RoleViewer, wantEmail: "a@b.com"},
		{name: "no at sign", tenantID: "t1", email: "ab.com", role: RoleViewer, err: ErrInvalidEmail},
		{name: "empty local part", tenantID: "t1", email: "@b.com", role: RoleViewer, err: ErrInvalidEmail},
		{name: "empty domain", tenantID: "t1", email: "a@", role: RoleViewer, err: ErrInvalidEmail},
		{name: "255 bytes", tenantID: "t1", email: strings.Repeat("a", 249) + "@b.com", role: RoleViewer, err: ErrInvalidEmail},
		{name: "owner role", tenantID: "t1", email: "a@b.com", role: RoleOwner, err: ErrInvalidRole},
		{name: "unknown role", tenantID: "t1", email: "a@b.com", role: "boss", err: ErrInvalidRole},
		{name: "empty tenant", email: "a@b.com", role: RoleEditor, err: ErrIncompleteMember},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			member, err := NewInvitation(testCase.tenantID, testCase.email, testCase.role)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (member.Email() != testCase.wantEmail || member.Status() != MemberInvited || member.IsActive()) {
				t.Fatalf("member = %+v", member)
			}
		})
	}
}

func TestRestoreMember_UnknownStatus(t *testing.T) {
	_, err := RestoreMember(MemberSnapshot{TenantID: "t1", UserID: "u1", Email: "a@b.com", Role: RoleViewer, Status: "banned"})
	if !errors.Is(err, ErrInvalidMemberStatus) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidMemberStatus)
	}
}

func TestMember_JoinTenant_Cases(t *testing.T) {
	invited, _ := NewInvitation("t1", "a@b.com", RoleEditor)
	if err := invited.JoinTenant(""); !errors.Is(err, ErrIncompleteMember) {
		t.Fatalf("error = %v, want %v", err, ErrIncompleteMember)
	}
	if err := invited.JoinTenant("u1"); err != nil {
		t.Fatal(err)
	}
	if !invited.IsActive() || invited.UserID() != "u1" {
		t.Fatalf("member = %+v", invited)
	}
	if err := invited.JoinTenant("u2"); !errors.Is(err, ErrInvitationNotPending) {
		t.Fatalf("error = %v, want %v", err, ErrInvitationNotPending)
	}
}

func TestMember_ChangeRole_Cases(t *testing.T) {
	member, _ := NewInvitation("t1", "a@b.com", RoleViewer)
	if err := member.ChangeRole(RoleEditor); err != nil || member.Role() != RoleEditor {
		t.Fatalf("role = %s, error = %v", member.Role(), err)
	}
	if err := member.ChangeRole("boss"); !errors.Is(err, ErrInvalidRole) || member.Role() != RoleEditor {
		t.Fatalf("role = %s, error = %v", member.Role(), err)
	}
}
