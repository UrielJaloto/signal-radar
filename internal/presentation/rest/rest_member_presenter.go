package rest

import "github.com/UrielJaloto/signal-radar/internal/services/membership"

type memberResponse struct {
	Email  string `json:"email"`
	Role   string `json:"role"`
	Status string `json:"status"`
}

func toMemberResponse(output membership.MemberOutput) memberResponse {
	return memberResponse{Email: output.Email, Role: output.Role, Status: output.Status}
}
