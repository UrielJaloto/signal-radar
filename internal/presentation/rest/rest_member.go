package rest

import (
	"context"
	"net/http"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
)

type MemberDirectory interface {
	InviteMember(ctx context.Context, requester actor.Actor, input membership.InviteInput) (membership.MemberOutput, error)
	ChangeMemberRole(ctx context.Context, requester actor.Actor, input membership.ChangeRoleInput) (membership.MemberOutput, error)
	RemoveMember(ctx context.Context, requester actor.Actor, email string) error
	ListMembers(ctx context.Context, requester actor.Actor, input membership.PageInput) (membership.MemberPage, error)
}

type MemberHandler struct {
	members MemberDirectory
}

func NewMemberHandler(members MemberDirectory) *MemberHandler {
	return &MemberHandler{members: members}
}

type inviteMemberRequest struct {
	Email string `json:"email"`
	Role  string `json:"role"`
}

type changeRoleRequest struct {
	Role string `json:"role"`
}

func (h *MemberHandler) InviteMember(writer http.ResponseWriter, request *http.Request) {
	var body inviteMemberRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	output, err := h.members.InviteMember(request.Context(), readActor(request.Context()), membership.InviteInput{Email: body.Email, Role: body.Role})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeCreated(writer, "/v1/members/"+output.Email, toMemberResponse(output))
}

func (h *MemberHandler) ListMembers(writer http.ResponseWriter, request *http.Request) {
	cursor, limit, err := parsePage(request)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	memberPage, err := h.members.ListMembers(request.Context(), readActor(request.Context()), membership.PageInput{Cursor: cursor, Limit: limit})
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, listResponse[memberResponse]{Items: convertItems(memberPage.Members, toMemberResponse), NextCursor: memberPage.NextCursor})
}

func (h *MemberHandler) ChangeMemberRole(writer http.ResponseWriter, request *http.Request) {
	var body changeRoleRequest
	if err := decodeJSON(request, &body); err != nil {
		writeError(writer, request, err)
		return
	}
	input := membership.ChangeRoleInput{Email: request.PathValue("email"), Role: body.Role}
	output, err := h.members.ChangeMemberRole(request.Context(), readActor(request.Context()), input)
	if err != nil {
		writeError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, toMemberResponse(output))
}

func (h *MemberHandler) RemoveMember(writer http.ResponseWriter, request *http.Request) {
	if err := h.members.RemoveMember(request.Context(), readActor(request.Context()), request.PathValue("email")); err != nil {
		writeError(writer, request, err)
		return
	}
	writer.WriteHeader(http.StatusNoContent)
}
