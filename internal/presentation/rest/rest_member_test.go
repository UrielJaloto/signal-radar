package rest

import (
	"context"
	"net/http"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
)

type fakeMembers struct {
	invited membership.InviteInput
	changed membership.ChangeRoleInput
	removed string
	failure error
}

func (f *fakeMembers) InviteMember(_ context.Context, _ actor.Actor, input membership.InviteInput) (membership.MemberOutput, error) {
	f.invited = input
	return membership.MemberOutput{Email: input.Email, Role: input.Role, Status: "invited"}, f.failure
}

func (f *fakeMembers) ChangeMemberRole(_ context.Context, _ actor.Actor, input membership.ChangeRoleInput) (membership.MemberOutput, error) {
	f.changed = input
	return membership.MemberOutput{Email: input.Email, Role: input.Role, Status: "active"}, f.failure
}

func (f *fakeMembers) RemoveMember(_ context.Context, _ actor.Actor, email string) error {
	f.removed = email
	return f.failure
}

func (f *fakeMembers) ListMembers(context.Context, actor.Actor, membership.PageInput) (membership.MemberPage, error) {
	return membership.MemberPage{Members: []membership.MemberOutput{{Email: "ada@example.com", Role: "owner", Status: "active"}}}, f.failure
}

func TestMemberHandler_InviteMember_Created(t *testing.T) {
	members := &fakeMembers{}
	response := serve(http.HandlerFunc(NewMemberHandler(members).InviteMember), resourceRequest(t, http.MethodPost, "/v1/members", `{"email":"bob@example.com","role":"viewer"}`))
	if response.Code != http.StatusCreated || response.Header().Get("Location") != "/v1/members/bob@example.com" || members.invited.Role != "viewer" {
		t.Fatalf("invite = %d %v", response.Code, response.Header())
	}
}

func TestMemberHandler_ChangeMemberRole_Updated(t *testing.T) {
	members := &fakeMembers{}
	request := withPathValue(resourceRequest(t, http.MethodPatch, "/v1/members/bob@example.com", `{"role":"editor"}`), "email", "bob@example.com")
	if response := serve(http.HandlerFunc(NewMemberHandler(members).ChangeMemberRole), request); response.Code != http.StatusOK || members.changed != (membership.ChangeRoleInput{Email: "bob@example.com", Role: "editor"}) {
		t.Fatalf("change = %d, input = %+v", response.Code, members.changed)
	}
}

func TestMemberHandler_RemoveMember_LastOwner(t *testing.T) {
	members := &fakeMembers{failure: membership.ErrLastOwner}
	if response := serve(http.HandlerFunc(NewMemberHandler(members).RemoveMember), resourceRequest(t, http.MethodDelete, "/v1/members/ada@example.com", "")); response.Code != http.StatusConflict {
		t.Fatalf("last owner = %d", response.Code)
	}
}

func TestMemberHandler_RemoveMember_Invitation(t *testing.T) {
	members := &fakeMembers{}
	request := withPathValue(resourceRequest(t, http.MethodDelete, "/v1/members/bob@example.com", ""), "email", "bob@example.com")
	if response := serve(http.HandlerFunc(NewMemberHandler(members).RemoveMember), request); response.Code != http.StatusNoContent || members.removed != "bob@example.com" {
		t.Fatalf("remove invitation = %d", response.Code)
	}
}

func TestMemberHandler_ListAndErrors(t *testing.T) {
	members := &fakeMembers{}
	handler := NewMemberHandler(members)
	if response := serve(http.HandlerFunc(handler.ListMembers), resourceRequest(t, http.MethodGet, "/v1/members", "")); response.Code != http.StatusOK {
		t.Fatalf("list = %d", response.Code)
	}
	for _, call := range []struct {
		handler http.HandlerFunc
		request string
		body    string
	}{{handler.InviteMember, http.MethodPost, `{`}, {handler.ChangeMemberRole, http.MethodPatch, `{`}, {handler.ListMembers, http.MethodGet, ""}} {
		target := "/v1/members"
		if call.body == "" {
			target += "?limit=x"
		}
		if response := serve(call.handler, resourceRequest(t, call.request, target, call.body)); response.Code != http.StatusBadRequest {
			t.Fatalf("%s bad input = %d", call.request, response.Code)
		}
	}
	members.failure = membership.ErrForbidden
	for _, call := range []http.HandlerFunc{handler.ListMembers} {
		if response := serve(call, resourceRequest(t, http.MethodGet, "/v1/members", "")); response.Code != http.StatusForbidden {
			t.Fatalf("forbidden list = %d", response.Code)
		}
	}
	if response := serve(http.HandlerFunc(handler.InviteMember), resourceRequest(t, http.MethodPost, "/v1/members", `{"email":"x@example.com","role":"owner"}`)); response.Code != http.StatusForbidden {
		t.Fatalf("forbidden invite = %d", response.Code)
	}
	if response := serve(http.HandlerFunc(handler.ChangeMemberRole), resourceRequest(t, http.MethodPatch, "/v1/members/x", `{"role":"owner"}`)); response.Code != http.StatusForbidden {
		t.Fatalf("forbidden change = %d", response.Code)
	}
}
