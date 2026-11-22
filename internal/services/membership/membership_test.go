package membership

import (
	"context"
	"errors"
	"maps"
	"net/netip"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var (
	now           = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clientAddress = netip.MustParseAddr("203.0.113.7")
	errStore      = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "database unavailable" }
func (unavailableError) Unavailable() bool { return true }

type memberStore struct {
	members         map[string]tenant.Member
	entries         []audit.Entry
	savedWorkspaces int
	saveCalls       int
	findError       error
	saveError       error
	auditError      error
	workspaceError  error
	runs            int
	locks           int
}

func newMemberStore(members ...tenant.Member) *memberStore {
	store := &memberStore{members: map[string]tenant.Member{}}
	for _, member := range members {
		store.members[memberKey(member.TenantID(), member.Email())] = member
	}
	return store
}

func memberKey(tenantID, email string) string {
	return tenantID + "/" + email
}

func (m *memberStore) CreateTenant(_ context.Context, _ tenant.Tenant, owner tenant.Member, entry audit.Entry) error {
	if m.workspaceError != nil {
		return m.workspaceError
	}
	m.savedWorkspaces++
	m.members[memberKey(owner.TenantID(), owner.Email())] = owner
	m.entries = append(m.entries, entry)
	return nil
}

func (m *memberStore) SaveMember(_ context.Context, member tenant.Member) error {
	m.saveCalls++
	if m.saveError != nil {
		return m.saveError
	}
	m.members[memberKey(member.TenantID(), member.Email())] = member
	return nil
}

func (m *memberStore) FindMemberByUser(_ context.Context, userID string) (tenant.Member, bool, error) {
	if m.findError != nil {
		return tenant.Member{}, false, m.findError
	}
	for _, member := range m.members {
		if member.UserID() == userID && userID != "" {
			return member, true, nil
		}
	}
	return tenant.Member{}, false, nil
}

func (m *memberStore) FindInvitationByEmail(_ context.Context, email string) (tenant.Member, bool, error) {
	for _, member := range m.members {
		if member.Email() == email && !member.IsActive() {
			return member, true, nil
		}
	}
	return tenant.Member{}, false, nil
}

func (m *memberStore) FindMemberByEmail(_ context.Context, tenantID, email string) (tenant.Member, bool, error) {
	member, isFound := m.members[memberKey(tenantID, email)]
	return member, isFound, nil
}

func (m *memberStore) CountOwners(_ context.Context, tenantID string) (int, error) {
	owners := 0
	for _, member := range m.members {
		if member.TenantID() == tenantID && member.Role() == tenant.RoleOwner && member.IsActive() {
			owners++
		}
	}
	return owners, nil
}

func (m *memberStore) ListMembers(_ context.Context, tenantID string, _ page.Cursor, limit page.Limit) ([]tenant.Member, page.Cursor, error) {
	listed := []tenant.Member{}
	for _, member := range m.members {
		if member.TenantID() == tenantID && len(listed) < int(limit) {
			listed = append(listed, member)
		}
	}
	return listed, page.Cursor{}, nil
}

func (m *memberStore) DeleteMember(_ context.Context, tenantID, email string) error {
	delete(m.members, memberKey(tenantID, email))
	return nil
}

func (m *memberStore) RecordEntry(_ context.Context, entry audit.Entry) error {
	if m.auditError != nil {
		return m.auditError
	}
	m.entries = append(m.entries, entry)
	return nil
}

func (m *memberStore) Run(ctx context.Context, _ string, work func(context.Context) error) error {
	m.runs++
	savedMembers := maps.Clone(m.members)
	savedEntries := len(m.entries)
	if err := work(ctx); err != nil {
		m.members = savedMembers
		m.entries = m.entries[:savedEntries]
		return err
	}
	return nil
}

func (m *memberStore) LockTenant(context.Context) error {
	m.locks++
	return nil
}

type fixedStamper struct{ sequence int }

func (f *fixedStamper) GenerateID() string {
	f.sequence++
	return "id-" + string(rune('a'+f.sequence))
}

func (f *fixedStamper) Now() time.Time { return now }

func newService(store *memberStore) *Service {
	return NewService(store, store, store, store, &fixedStamper{})
}

func activeMember(t *testing.T, tenantID, userID, email, role string) tenant.Member {
	t.Helper()
	member, err := tenant.RestoreMember(tenant.MemberSnapshot{TenantID: tenantID, UserID: userID, Email: email, Role: role, Status: tenant.MemberActive})
	if err != nil {
		t.Fatal(err)
	}
	return member
}

func invitedMember(t *testing.T, tenantID, email, role string) tenant.Member {
	t.Helper()
	member, err := tenant.NewInvitation(tenantID, email, role)
	if err != nil {
		t.Fatal(err)
	}
	return member
}

func userActor(t *testing.T, tenantID, userID, role string) actor.Actor {
	t.Helper()
	requester, err := actor.NewUserActor(actor.UserInput{TenantID: tenantID, UserID: userID, Role: role, RequestID: "r1", ClientAddress: clientAddress})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func resolveInput(userID, email string, isVerified bool) ResolveMemberInput {
	return ResolveMemberInput{UserID: userID, Email: email, RequestID: "r1", IsEmailVerified: isVerified, ClientAddress: clientAddress}
}

func lastAction(store *memberStore) string {
	if len(store.entries) == 0 {
		return ""
	}
	return store.entries[len(store.entries)-1].Action()
}

func TestService_ResolveMember_ExistingMember(t *testing.T) {
	store := newMemberStore(activeMember(t, "t1", "u1", "ana@x.com", tenant.RoleEditor))
	resolved, err := newService(store).ResolveMember(context.Background(), resolveInput("u1", "ana@x.com", true))
	if err != nil || resolved != (ResolvedMember{TenantID: "t1", UserID: "u1", Email: "ana@x.com", Role: tenant.RoleEditor}) {
		t.Fatalf("resolved = %+v, error = %v", resolved, err)
	}
	if store.saveCalls != 0 || store.savedWorkspaces != 0 {
		t.Fatal("an existing member was saved")
	}
}

func TestService_FindActiveMember_Cases(t *testing.T) {
	store := newMemberStore(activeMember(t, "t1", "u1", "ana@x.com", tenant.RoleOwner))
	service := newService(store)
	if resolved, err := service.FindActiveMember(context.Background(), FindMemberInput{UserID: "u1"}); err != nil || resolved.TenantID != "t1" {
		t.Fatalf("resolved = %+v, error = %v", resolved, err)
	}
	if _, err := service.FindActiveMember(context.Background(), FindMemberInput{UserID: "u2"}); !errors.Is(err, ErrMemberNotFound) || store.saveCalls != 0 {
		t.Fatalf("error = %v, saves = %d", err, store.saveCalls)
	}
	store.findError = unavailableError{}
	var unavailable interface{ Unavailable() bool }
	if _, err := service.FindActiveMember(context.Background(), FindMemberInput{UserID: "u1"}); !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want an unavailable error", err)
	}
}

func TestService_ResolveMember_PendingInvitation(t *testing.T) {
	store := newMemberStore(invitedMember(t, "t1", "ana@x.com", tenant.RoleEditor))
	service := newService(store)
	if _, err := service.ResolveMember(context.Background(), resolveInput("u1", "ana@x.com", false)); !errors.Is(err, ErrEmailNotVerified) || store.saveCalls != 0 {
		t.Fatalf("error = %v, saves = %d", err, store.saveCalls)
	}
	resolved, err := service.ResolveMember(context.Background(), resolveInput("u1", "Ana@x.com", true))
	if err != nil || resolved.TenantID != "t1" || resolved.UserID != "u1" || resolved.Role != tenant.RoleEditor {
		t.Fatalf("resolved = %+v, error = %v", resolved, err)
	}
	if store.runs != 1 || lastAction(store) != audit.ActionMemberJoined || !store.members[memberKey("t1", "ana@x.com")].IsActive() {
		t.Fatalf("runs = %d, action = %s", store.runs, lastAction(store))
	}
}

func TestService_ResolveMember_NewUser(t *testing.T) {
	store := newMemberStore()
	resolved, err := newService(store).ResolveMember(context.Background(), resolveInput("u1", "ana@x.com", true))
	if err != nil || resolved.Role != tenant.RoleOwner || resolved.UserID != "u1" {
		t.Fatalf("resolved = %+v, error = %v", resolved, err)
	}
	if store.savedWorkspaces != 1 || len(store.entries) != 1 || lastAction(store) != audit.ActionTenantCreated {
		t.Fatalf("workspaces = %d, entries = %d", store.savedWorkspaces, len(store.entries))
	}
	if store.entries[0].TenantID() != resolved.TenantID {
		t.Fatal("audit entry of another tenant")
	}
}

func TestBuildWorkspaceName_Cases(t *testing.T) {
	if name := buildWorkspaceName("ana@x.com"); name != "ana's workspace" {
		t.Fatalf("name = %q", name)
	}
	long := buildWorkspaceName("ééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé@x.com")
	if count := len([]rune(long)); count != maximumWorkspaceLength {
		t.Fatalf("name has %d runes", count)
	}
}

func TestService_ResolveMember_ConcurrentFirstLogin(t *testing.T) {
	store := newMemberStore()
	store.workspaceError = tenant.ErrDuplicateMember
	service := newService(store)
	winner := activeMember(t, "t9", "u1", "ana@x.com", tenant.RoleOwner)
	store.members[memberKey("t9", "ana@x.com")] = winner
	store.findError = nil
	resolved, err := service.createWorkspace(context.Background(), resolveInput("u1", "ana@x.com", true))
	if err != nil || resolved.TenantID != "t9" || len(store.entries) != 0 {
		t.Fatalf("resolved = %+v, error = %v, entries = %d", resolved, err, len(store.entries))
	}
}

func TestService_ResolveMember_RepositoryFailure(t *testing.T) {
	store := newMemberStore()
	store.workspaceError = errStore
	_, err := newService(store).ResolveMember(context.Background(), resolveInput("u1", "ana@x.com", true))
	if !errors.Is(err, errStore) || len(store.entries) != 0 {
		t.Fatalf("error = %v, entries = %d", err, len(store.entries))
	}
}

func TestService_InviteMember_Cases(t *testing.T) {
	store := newMemberStore(
		activeMember(t, "t1", "u1", "owner@x.com", tenant.RoleOwner),
		activeMember(t, "t2", "u9", "busy@y.com", tenant.RoleOwner),
	)
	service := newService(store)
	owner := userActor(t, "t1", "u1", tenant.RoleOwner)
	first, err := service.InviteMember(context.Background(), owner, InviteInput{Email: "new@x.com", Role: tenant.RoleViewer})
	if err != nil || first.Status != tenant.MemberInvited || lastAction(store) != audit.ActionMemberInvited {
		t.Fatalf("output = %+v, error = %v", first, err)
	}
	if _, err := service.InviteMember(context.Background(), userActor(t, "t1", "u2", tenant.RoleEditor), InviteInput{Email: "a@x.com", Role: tenant.RoleViewer}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	if _, err := service.InviteMember(context.Background(), owner, InviteInput{Email: "new@x.com", Role: tenant.RoleViewer}); !errors.Is(err, ErrMemberExists) {
		t.Fatalf("error = %v, want %v", err, ErrMemberExists)
	}
	other, err := service.InviteMember(context.Background(), owner, InviteInput{Email: "busy@y.com", Role: tenant.RoleViewer})
	if err != nil || other.Status != first.Status || other.UserID != "" {
		t.Fatalf("output = %+v, error = %v", other, err)
	}
	store.auditError = errStore
	_, err = service.InviteMember(context.Background(), owner, InviteInput{Email: "late@x.com", Role: tenant.RoleViewer})
	if _, isSaved := store.members[memberKey("t1", "late@x.com")]; !errors.Is(err, errStore) || isSaved {
		t.Fatalf("error = %v, saved = %v", err, isSaved)
	}
}

func TestService_InviteMember_InvalidInvitation(t *testing.T) {
	owner := userActor(t, "t1", "u1", tenant.RoleOwner)
	store := newMemberStore()
	if _, err := newService(store).InviteMember(context.Background(), owner, InviteInput{Email: "x", Role: tenant.RoleViewer}); !errors.Is(err, tenant.ErrInvalidEmail) {
		t.Fatalf("error = %v", err)
	}
	store.saveError = errStore
	if _, err := newService(store).InviteMember(context.Background(), owner, InviteInput{Email: "a@x.com", Role: tenant.RoleViewer}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v", err)
	}
}

func TestService_ChangeMemberRole_Cases(t *testing.T) {
	store := newMemberStore(
		activeMember(t, "t1", "u1", "owner@x.com", tenant.RoleOwner),
		activeMember(t, "t1", "u2", "viewer@x.com", tenant.RoleViewer),
		activeMember(t, "t2", "u3", "other@y.com", tenant.RoleViewer),
	)
	service := newService(store)
	owner := userActor(t, "t1", "u1", tenant.RoleOwner)
	changed, err := service.ChangeMemberRole(context.Background(), owner, ChangeRoleInput{Email: "viewer@x.com", Role: tenant.RoleEditor})
	if err != nil || changed.Role != tenant.RoleEditor || lastAction(store) != audit.ActionMemberRoleChanged {
		t.Fatalf("output = %+v, error = %v", changed, err)
	}
	if _, err := service.ChangeMemberRole(context.Background(), owner, ChangeRoleInput{Email: "owner@x.com", Role: tenant.RoleEditor}); !errors.Is(err, ErrLastOwner) {
		t.Fatalf("error = %v, want %v", err, ErrLastOwner)
	}
	if _, err := service.ChangeMemberRole(context.Background(), owner, ChangeRoleInput{Email: "other@y.com", Role: tenant.RoleEditor}); !errors.Is(err, ErrMemberNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrMemberNotFound)
	}
	if _, err := service.ChangeMemberRole(context.Background(), owner, ChangeRoleInput{Email: "viewer@x.com", Role: "boss"}); !errors.Is(err, tenant.ErrInvalidRole) {
		t.Fatalf("error = %v, want %v", err, tenant.ErrInvalidRole)
	}
	if _, err := service.ChangeMemberRole(context.Background(), userActor(t, "t1", "u2", tenant.RoleEditor), ChangeRoleInput{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	store.saveError = errStore
	if _, err := service.ChangeMemberRole(context.Background(), owner, ChangeRoleInput{Email: "viewer@x.com", Role: tenant.RoleViewer}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_RemoveMember_Cases(t *testing.T) {
	store := newMemberStore(
		activeMember(t, "t1", "u1", "owner@x.com", tenant.RoleOwner),
		activeMember(t, "t1", "u2", "editor@x.com", tenant.RoleEditor),
		invitedMember(t, "t1", "pending@x.com", tenant.RoleViewer),
	)
	service := newService(store)
	owner := userActor(t, "t1", "u1", tenant.RoleOwner)
	if err := service.RemoveMember(context.Background(), owner, "editor@x.com"); err != nil || lastAction(store) != audit.ActionMemberRemoved {
		t.Fatalf("error = %v", err)
	}
	if err := service.RemoveMember(context.Background(), owner, "owner@x.com"); !errors.Is(err, ErrLastOwner) {
		t.Fatalf("error = %v, want %v", err, ErrLastOwner)
	}
	store.members[memberKey("t1", "second@x.com")] = activeMember(t, "t1", "u5", "second@x.com", tenant.RoleOwner)
	if err := service.RemoveMember(context.Background(), userActor(t, "t1", "u5", tenant.RoleOwner), "second@x.com"); err != nil {
		t.Fatalf("error = %v", err)
	}
	if err := service.RemoveMember(context.Background(), owner, "pending@x.com"); err != nil {
		t.Fatalf("error = %v", err)
	}
	if _, isFound := store.members[memberKey("t1", "pending@x.com")]; isFound {
		t.Fatal("invitation not deleted")
	}
	if err := service.RemoveMember(context.Background(), owner, "ghost@x.com"); !errors.Is(err, ErrMemberNotFound) {
		t.Fatalf("error = %v, want %v", err, ErrMemberNotFound)
	}
	if err := service.RemoveMember(context.Background(), userActor(t, "t1", "u2", tenant.RoleViewer), "x@x.com"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
}

func TestService_ListMembers_Cases(t *testing.T) {
	store := newMemberStore(activeMember(t, "t1", "u1", "owner@x.com", tenant.RoleOwner))
	service := newService(store)
	owner := userActor(t, "t1", "u1", tenant.RoleOwner)
	listed, err := service.ListMembers(context.Background(), owner, PageInput{})
	if err != nil || len(listed.Members) != 1 || listed.NextCursor != "" {
		t.Fatalf("page = %+v, error = %v", listed, err)
	}
	if _, err := service.ListMembers(context.Background(), userActor(t, "t1", "u2", tenant.RoleViewer), PageInput{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("error = %v, want %v", err, ErrForbidden)
	}
	if _, err := service.ListMembers(context.Background(), owner, PageInput{Limit: 101}); !errors.Is(err, page.ErrInvalidLimit) {
		t.Fatalf("error = %v, want %v", err, page.ErrInvalidLimit)
	}
	if _, err := service.ListMembers(context.Background(), owner, PageInput{Cursor: "!!"}); !errors.Is(err, page.ErrInvalidCursor) {
		t.Fatalf("error = %v, want %v", err, page.ErrInvalidCursor)
	}
}

func TestToMemberPage_EncodesNextCursor(t *testing.T) {
	cursor, _ := page.NewCursor(now, "m1")
	if got := toMemberPage(nil, cursor); got.NextCursor != cursor.Encode() || len(got.Members) != 0 {
		t.Fatalf("page = %+v", got)
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	store := newMemberStore(activeMember(t, "t1", "u1", "owner@x.com", tenant.RoleOwner))
	service := newService(store)
	owner := userActor(t, "t1", "u1", tenant.RoleOwner)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := []func() error{
		func() error { _, err := service.FindActiveMember(ctx, FindMemberInput{UserID: "u1"}); return err },
		func() error {
			_, err := service.ResolveMember(ctx, resolveInput("u1", "owner@x.com", true))
			return err
		},
		func() error {
			_, err := service.InviteMember(ctx, owner, InviteInput{Email: "a@x.com", Role: tenant.RoleViewer})
			return err
		},
		func() error {
			_, err := service.ChangeMemberRole(ctx, owner, ChangeRoleInput{Email: "owner@x.com"})
			return err
		},
		func() error { return service.RemoveMember(ctx, owner, "owner@x.com") },
		func() error { _, err := service.ListMembers(ctx, owner, PageInput{}); return err },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
	if store.runs != 0 || store.saveCalls != 0 {
		t.Fatalf("runs = %d, saves = %d", store.runs, store.saveCalls)
	}
}
