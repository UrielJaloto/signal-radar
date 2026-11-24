package authentication

import (
	"context"

	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

type SignIn interface {
	AuthenticateToken(ctx context.Context, token string) (signin.Identity, error)
	OpenSession(ctx context.Context, value string) (signin.Session, error)
	FinishLogin(ctx context.Context, input signin.FinishLoginInput) (signin.Identity, error)
	IssueSession(identity signin.Identity) (string, error)
}

type MemberDirectory interface {
	FindActiveMember(ctx context.Context, input membership.FindMemberInput) (membership.ResolvedMember, error)
	ResolveMember(ctx context.Context, input membership.ResolveMemberInput) (membership.ResolvedMember, error)
}

type KeyAuthenticator interface {
	AuthenticateKey(ctx context.Context, token string) (access.KeyPrincipal, error)
}

type Service struct {
	signIn  SignIn
	members MemberDirectory
	keys    KeyAuthenticator
}

func NewService(signIn SignIn, members MemberDirectory, keys KeyAuthenticator) *Service {
	return &Service{signIn: signIn, members: members, keys: keys}
}

func (s *Service) AuthenticateBearer(ctx context.Context, token string) (Principal, error) {
	identity, err := s.signIn.AuthenticateToken(ctx, token)
	if err != nil {
		return Principal{}, err
	}
	return s.findActiveMember(ctx, identity.UserID)
}

func (s *Service) AuthenticateSession(ctx context.Context, value string) (SessionPrincipal, error) {
	session, err := s.signIn.OpenSession(ctx, value)
	if err != nil {
		return SessionPrincipal{}, err
	}
	principal, err := s.findActiveMember(ctx, session.UserID)
	if err != nil {
		return SessionPrincipal{}, err
	}
	return SessionPrincipal{Principal: principal, CSRFToken: session.CSRFToken}, nil
}

func (s *Service) AuthenticateKey(ctx context.Context, token string) (Principal, error) {
	key, err := s.keys.AuthenticateKey(ctx, token)
	if err != nil {
		return Principal{}, err
	}
	return Principal{TenantID: key.TenantID, APIKeyID: key.KeyID, Scopes: key.Scopes}, nil
}

func (s *Service) CompleteLogin(ctx context.Context, input LoginInput) (string, error) {
	identity, err := s.signIn.FinishLogin(ctx, signin.FinishLoginInput{Code: input.Code, State: input.State, LoginCookie: input.LoginCookie})
	if err != nil {
		return "", err
	}
	_, err = s.members.ResolveMember(ctx, membership.ResolveMemberInput{
		UserID: identity.UserID, Email: identity.Email, RequestID: input.RequestID,
		IsEmailVerified: identity.IsEmailVerified, ClientAddress: input.ClientAddress,
	})
	if err != nil {
		return "", err
	}
	return s.signIn.IssueSession(identity)
}

func (s *Service) findActiveMember(ctx context.Context, userID string) (Principal, error) {
	member, err := s.members.FindActiveMember(ctx, membership.FindMemberInput{UserID: userID})
	if err != nil {
		return Principal{}, err
	}
	return Principal{TenantID: member.TenantID, UserID: member.UserID, Email: member.Email, Role: member.Role}, nil
}
