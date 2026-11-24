package authentication

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/services/access"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

type serviceDoubles struct {
	calls       []string
	signInError error
	memberError error
	keyError    error
	isVerified  bool
	lastResolve membership.ResolveMemberInput
}

func (d *serviceDoubles) AuthenticateToken(context.Context, string) (signin.Identity, error) {
	d.calls = append(d.calls, "authenticate token")
	return signin.Identity{UserID: "u1"}, d.signInError
}

func (d *serviceDoubles) OpenSession(context.Context, string) (signin.Session, error) {
	d.calls = append(d.calls, "open session")
	return signin.Session{UserID: "u1", CSRFToken: "csrf"}, d.signInError
}

func (d *serviceDoubles) FinishLogin(context.Context, signin.FinishLoginInput) (signin.Identity, error) {
	d.calls = append(d.calls, "finish login")
	return signin.Identity{UserID: "u1", Email: "ana@example.com", IsEmailVerified: d.isVerified}, d.signInError
}

func (d *serviceDoubles) IssueSession(signin.Identity) (string, error) {
	d.calls = append(d.calls, "issue session")
	return "sealed-session", nil
}

func (d *serviceDoubles) FindActiveMember(context.Context, membership.FindMemberInput) (membership.ResolvedMember, error) {
	d.calls = append(d.calls, "find member")
	return membership.ResolvedMember{TenantID: "t1", UserID: "u1", Email: "ana@example.com", Role: tenant.RoleEditor}, d.memberError
}

func (d *serviceDoubles) ResolveMember(_ context.Context, input membership.ResolveMemberInput) (membership.ResolvedMember, error) {
	d.calls = append(d.calls, "resolve member")
	d.lastResolve = input
	if !input.IsEmailVerified {
		return membership.ResolvedMember{}, membership.ErrEmailNotVerified
	}
	return membership.ResolvedMember{TenantID: "t1", UserID: "u1"}, nil
}

func (d *serviceDoubles) AuthenticateKey(context.Context, string) (access.KeyPrincipal, error) {
	d.calls = append(d.calls, "authenticate key")
	return access.KeyPrincipal{KeyID: "k1", TenantID: "t1", Scopes: []string{"signals:read"}}, d.keyError
}

func newService(doubles *serviceDoubles) *Service {
	return NewService(doubles, doubles, doubles)
}

func assertCalls(t *testing.T, doubles *serviceDoubles, want ...string) {
	t.Helper()
	if !slices.Equal(doubles.calls, want) {
		t.Fatalf("calls = %v, want %v", doubles.calls, want)
	}
}

func TestService_AuthenticateBearer_Cases(t *testing.T) {
	cases := []struct {
		name    string
		doubles *serviceDoubles
		calls   []string
		err     error
	}{
		{name: "valid", doubles: &serviceDoubles{}, calls: []string{"authenticate token", "find member"}},
		{name: "invalid token", doubles: &serviceDoubles{signInError: signin.ErrInvalidToken}, calls: []string{"authenticate token"}, err: signin.ErrInvalidToken},
		{name: "no active member", doubles: &serviceDoubles{memberError: membership.ErrMemberNotFound}, calls: []string{"authenticate token", "find member"}, err: membership.ErrMemberNotFound},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			principal, err := newService(testCase.doubles).AuthenticateBearer(context.Background(), "token")
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (principal.TenantID != "t1" || principal.Role != tenant.RoleEditor) {
				t.Fatalf("principal = %+v", principal)
			}
			assertCalls(t, testCase.doubles, testCase.calls...)
		})
	}
}

func TestService_AuthenticateSession_Cases(t *testing.T) {
	doubles := &serviceDoubles{}
	session, err := newService(doubles).AuthenticateSession(context.Background(), "sealed")
	if err != nil || session.CSRFToken != "csrf" || session.Principal.TenantID != "t1" {
		t.Fatalf("session = %+v, error = %v", session, err)
	}
	assertCalls(t, doubles, "open session", "find member")
	revoked := &serviceDoubles{signInError: signin.ErrSessionRevoked}
	if _, err := newService(revoked).AuthenticateSession(context.Background(), "sealed"); !errors.Is(err, signin.ErrSessionRevoked) {
		t.Fatalf("error = %v, want %v", err, signin.ErrSessionRevoked)
	}
	removed := &serviceDoubles{memberError: membership.ErrMemberNotFound}
	if _, err := newService(removed).AuthenticateSession(context.Background(), "sealed"); !errors.Is(err, membership.ErrMemberNotFound) {
		t.Fatalf("error = %v, want %v", err, membership.ErrMemberNotFound)
	}
}

func TestService_AuthenticateKey_Cases(t *testing.T) {
	doubles := &serviceDoubles{}
	principal, err := newService(doubles).AuthenticateKey(context.Background(), "key")
	if err != nil || principal.TenantID != "t1" || principal.APIKeyID != "k1" || !slices.Equal(principal.Scopes, []string{"signals:read"}) {
		t.Fatalf("principal = %+v, error = %v", principal, err)
	}
	assertCalls(t, doubles, "authenticate key")
	revoked := &serviceDoubles{keyError: access.ErrInvalidCredentials}
	if _, err := newService(revoked).AuthenticateKey(context.Background(), "key"); !errors.Is(err, access.ErrInvalidCredentials) {
		t.Fatalf("error = %v, want %v", err, access.ErrInvalidCredentials)
	}
}

func TestService_CompleteLogin_Cases(t *testing.T) {
	cases := []struct {
		name    string
		doubles *serviceDoubles
		calls   []string
		err     error
	}{
		{name: "new user", doubles: &serviceDoubles{isVerified: true}, calls: []string{"finish login", "resolve member", "issue session"}},
		{name: "unverified email", doubles: &serviceDoubles{}, calls: []string{"finish login", "resolve member"}, err: membership.ErrEmailNotVerified},
		{name: "bad state", doubles: &serviceDoubles{signInError: signin.ErrInvalidLogin}, calls: []string{"finish login"}, err: signin.ErrInvalidLogin},
	}
	address := netip.MustParseAddr("203.0.113.7")
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			sealed, err := newService(testCase.doubles).CompleteLogin(context.Background(), LoginInput{Code: "c", State: "s", LoginCookie: "l", RequestID: "r1", ClientAddress: address})
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (sealed != "sealed-session" || testCase.doubles.lastResolve.ClientAddress != address || testCase.doubles.lastResolve.RequestID != "r1") {
				t.Fatalf("sealed = %s, resolve = %+v", sealed, testCase.doubles.lastResolve)
			}
			assertCalls(t, testCase.doubles, testCase.calls...)
		})
	}
}
