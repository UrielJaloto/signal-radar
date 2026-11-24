package signin

import "time"

type Identity struct {
	UserID          string
	Email           string
	IDToken         string
	IsEmailVerified bool
}

type AuthorizationRequest struct {
	State        string
	Nonce        string
	CodeVerifier string
}

type LoginState struct {
	State        string
	Nonce        string
	CodeVerifier string
	ExpiresAt    time.Time
}

type CodeExchange struct {
	Code         string
	CodeVerifier string
	Nonce        string
}

type LoginStart struct {
	AuthorizationURL string
	LoginCookie      string
}

type FinishLoginInput struct {
	Code        string
	State       string
	LoginCookie string
}

type Session struct {
	SessionID   string
	UserID      string
	Email       string
	IDTokenHint string
	CSRFToken   string
	ExpiresAt   time.Time
}
