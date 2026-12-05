package signin

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"time"
)

const (
	loginLifetime      = 10 * time.Minute
	loginSecretCount   = 3
	sessionSecretCount = 2
)

var (
	ErrInvalidLogin        = errors.New("invalid login")
	ErrInvalidSession      = errors.New("invalid session")
	ErrSessionExpired      = errors.New("session expired")
	ErrSessionRevoked      = errors.New("session revoked")
	ErrInvalidToken        = errors.New("invalid access token")
	ErrProviderUnavailable = errors.New("identity provider unavailable")
)

type IdentityProvider interface {
	BuildAuthorizationURL(request AuthorizationRequest) (string, error)
	ExchangeCode(ctx context.Context, exchange CodeExchange) (Identity, error)
	VerifyAccessToken(ctx context.Context, token string) (Identity, error)
	BuildLogoutURL(idTokenHint string) (string, error)
}

type Sealer interface {
	SealLogin(state LoginState) (string, error)
	OpenLogin(value string) (LoginState, error)
	SealSession(session Session) (string, error)
	OpenSealedSession(value string) (Session, error)
}

type SecretIssuer interface {
	IssueSecret() (string, error)
}

type Clock interface {
	Now() time.Time
}

type SessionRevoker interface {
	RevokeSession(ctx context.Context, sessionID string, until time.Time) error
	IsRevoked(ctx context.Context, sessionID string) (bool, error)
}

type Service struct {
	provider IdentityProvider
	sealer   Sealer
	secrets  SecretIssuer
	clock    Clock
	revoker  SessionRevoker
	lifetime time.Duration
}

func NewService(provider IdentityProvider, sealer Sealer, secrets SecretIssuer, clock Clock, revoker SessionRevoker, lifetime time.Duration) *Service {
	return &Service{provider: provider, sealer: sealer, secrets: secrets, clock: clock, revoker: revoker, lifetime: lifetime}
}

func (s *Service) StartLogin() (LoginStart, error) {
	values, err := s.issueSecrets(loginSecretCount)
	if err != nil {
		return LoginStart{}, err
	}
	state := LoginState{State: values[0], Nonce: values[1], CodeVerifier: values[2], ExpiresAt: s.clock.Now().Add(loginLifetime)}
	authorizationURL, err := s.provider.BuildAuthorizationURL(AuthorizationRequest{State: state.State, Nonce: state.Nonce, CodeVerifier: state.CodeVerifier})
	if err != nil {
		return LoginStart{}, fmt.Errorf("building authorization url: %w", err)
	}
	cookie, err := s.sealer.SealLogin(state)
	if err != nil {
		return LoginStart{}, fmt.Errorf("sealing login state: %w", err)
	}
	return LoginStart{AuthorizationURL: authorizationURL, LoginCookie: cookie}, nil
}

func (s *Service) FinishLogin(ctx context.Context, input FinishLoginInput) (Identity, error) {
	if err := ctx.Err(); err != nil {
		return Identity{}, err
	}
	state, err := s.sealer.OpenLogin(input.LoginCookie)
	if err != nil || !s.clock.Now().Before(state.ExpiresAt) || !isEqualSecret(state.State, input.State) {
		return Identity{}, ErrInvalidLogin
	}
	identity, err := s.provider.ExchangeCode(ctx, CodeExchange{Code: input.Code, CodeVerifier: state.CodeVerifier, Nonce: state.Nonce})
	if err != nil {
		return Identity{}, fmt.Errorf("exchanging authorization code: %w", err)
	}
	return identity, nil
}

func (s *Service) IssueSession(identity Identity) (string, error) {
	values, err := s.issueSecrets(sessionSecretCount)
	if err != nil {
		return "", err
	}
	session := Session{
		SessionID: values[0], UserID: identity.UserID, Email: identity.Email, IDTokenHint: identity.IDToken,
		CSRFToken: values[1], ExpiresAt: s.clock.Now().Add(s.lifetime),
	}
	sealed, err := s.sealer.SealSession(session)
	if err != nil {
		return "", fmt.Errorf("sealing session: %w", err)
	}
	return sealed, nil
}

func (s *Service) OpenSession(ctx context.Context, value string) (Session, error) {
	if err := ctx.Err(); err != nil {
		return Session{}, err
	}
	session, err := s.sealer.OpenSealedSession(value)
	if err != nil {
		return Session{}, ErrInvalidSession
	}
	if !s.clock.Now().Before(session.ExpiresAt) {
		return Session{}, ErrSessionExpired
	}
	isRevoked, err := s.revoker.IsRevoked(ctx, session.SessionID)
	if err != nil {
		return Session{}, fmt.Errorf("checking session revocation: %w", err)
	}
	if isRevoked {
		return Session{}, ErrSessionRevoked
	}
	return session, nil
}

func (s *Service) RevokeSession(ctx context.Context, session Session) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.revoker.RevokeSession(ctx, session.SessionID, session.ExpiresAt); err != nil {
		return fmt.Errorf("revoking session: %w", err)
	}
	return nil
}

func (s *Service) AuthenticateToken(ctx context.Context, token string) (Identity, error) {
	if err := ctx.Err(); err != nil {
		return Identity{}, err
	}
	if token == "" {
		return Identity{}, ErrInvalidToken
	}
	identity, err := s.provider.VerifyAccessToken(ctx, token)
	if errors.Is(err, ErrProviderUnavailable) {
		return Identity{}, err
	}
	if err != nil {
		return Identity{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	return identity, nil
}

func (s *Service) BuildLogoutURL(session Session) (string, error) {
	logoutURL, err := s.provider.BuildLogoutURL(session.IDTokenHint)
	if err != nil {
		return "", fmt.Errorf("building logout url: %w", err)
	}
	return logoutURL, nil
}

func (s *Service) issueSecrets(count int) ([]string, error) {
	values := make([]string, 0, count)
	for range count {
		value, err := s.secrets.IssueSecret()
		if err != nil {
			return nil, fmt.Errorf("issuing secret: %w", err)
		}
		values = append(values, value)
	}
	return values, nil
}

func isEqualSecret(expected, received string) bool {
	return subtle.ConstantTimeCompare([]byte(expected), []byte(received)) == 1
}
