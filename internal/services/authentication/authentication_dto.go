package authentication

import "net/netip"

type Principal struct {
	TenantID string
	UserID   string
	Email    string
	Role     string
	APIKeyID string
	Scopes   []string
}

type SessionPrincipal struct {
	Principal Principal
	CSRFToken string
}

type LoginInput struct {
	Code          string
	State         string
	LoginCookie   string
	RequestID     string
	ClientAddress netip.Addr
}
