package signin

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"
)

var (
	now         = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	errProvider = errors.New("provider rejected")
	errStore    = errors.New("store failed")
	errTampered = errors.New("tampered value")
)

type signinFakes struct {
	at                   time.Time
	secretSequence       int
	secretError          error
	lastAuthorization    AuthorizationRequest
	lastExchange         CodeExchange
	providerError        error
	logins               map[string]LoginState
	sessions             map[string]Session
	revoked              map[string]time.Time
	revocationError      error
	sealError            error
	authorizationURLFail error
}

func newSigninFakes() *signinFakes {
	return &signinFakes{at: now, logins: map[string]LoginState{}, sessions: map[string]Session{}, revoked: map[string]time.Time{}}
}

func (f *signinFakes) Now() time.Time { return f.at }

func (f *signinFakes) IssueSecret() (string, error) {
	f.secretSequence++
	return "secret-" + strconv.Itoa(f.secretSequence), f.secretError
}

func (f *signinFakes) BuildAuthorizationURL(request AuthorizationRequest) (string, error) {
	f.lastAuthorization = request
	return "https://id.example.com/auth?state=" + request.State, f.authorizationURLFail
}

func (f *signinFakes) ExchangeCode(_ context.Context, exchange CodeExchange) (Identity, error) {
	f.lastExchange = exchange
	return Identity{UserID: "u1", Email: "ana@example.com", IDToken: "id-token"}, f.providerError
}

func (f *signinFakes) VerifyAccessToken(_ context.Context, _ string) (Identity, error) {
	return Identity{UserID: "u1"}, f.providerError
}

func (f *signinFakes) BuildLogoutURL(idTokenHint string) (string, error) {
	return "https://id.example.com/logout?hint=" + idTokenHint, f.providerError
}

func (f *signinFakes) SealLogin(state LoginState) (string, error) {
	sealed := "login-" + strconv.Itoa(len(f.logins))
	f.logins[sealed] = state
	return sealed, f.sealError
}

func (f *signinFakes) OpenLogin(value string) (LoginState, error) {
	state, isFound := f.logins[value]
	if !isFound {
		return LoginState{}, errTampered
	}
	return state, nil
}

func (f *signinFakes) SealSession(session Session) (string, error) {
	sealed := "session-" + strconv.Itoa(len(f.sessions))
	f.sessions[sealed] = session
	return sealed, f.sealError
}

func (f *signinFakes) OpenSealedSession(value string) (Session, error) {
	session, isFound := f.sessions[value]
	if !isFound {
		return Session{}, errTampered
	}
	return session, nil
}

func (f *signinFakes) RevokeSession(_ context.Context, sessionID string, until time.Time) error {
	if f.revocationError != nil {
		return f.revocationError
	}
	f.revoked[sessionID] = until
	return nil
}

func (f *signinFakes) IsRevoked(_ context.Context, sessionID string) (bool, error) {
	_, isRevoked := f.revoked[sessionID]
	return isRevoked, f.revocationError
}

func newService(fakes *signinFakes) *Service {
	return NewService(fakes, fakes, fakes, fakes, fakes, 8*time.Hour)
}

func TestService_StartLogin_PKCE(t *testing.T) {
	fakes := newSigninFakes()
	started, err := newService(fakes).StartLogin()
	if err != nil {
		t.Fatal(err)
	}
	state, err := fakes.OpenLogin(started.LoginCookie)
	if err != nil || state.CodeVerifier != fakes.lastAuthorization.CodeVerifier || state.State != fakes.lastAuthorization.State || state.Nonce != fakes.lastAuthorization.Nonce {
		t.Fatalf("state = %+v, authorization = %+v", state, fakes.lastAuthorization)
	}
	if !state.ExpiresAt.Equal(now.Add(10*time.Minute)) || state.State == state.CodeVerifier || started.AuthorizationURL == "" {
		t.Fatalf("state = %+v, start = %+v", state, started)
	}
}

func TestService_StartLogin_Failures(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(fakes *signinFakes)
	}{
		{name: "secret", prepare: func(fakes *signinFakes) { fakes.secretError = errStore }},
		{name: "authorization url", prepare: func(fakes *signinFakes) { fakes.authorizationURLFail = errStore }},
		{name: "seal", prepare: func(fakes *signinFakes) { fakes.sealError = errStore }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newSigninFakes()
			testCase.prepare(fakes)
			if _, err := newService(fakes).StartLogin(); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_FinishLogin_Cases(t *testing.T) {
	cases := []struct {
		name          string
		state         string
		cookie        string
		elapsed       time.Duration
		providerError error
		err           error
	}{
		{name: "valid", state: "secret-1", cookie: "login-0"},
		{name: "other state", state: "secret-9", cookie: "login-0", err: ErrInvalidLogin},
		{name: "cookie older than 10 minutes", state: "secret-1", cookie: "login-0", elapsed: 10 * time.Minute, err: ErrInvalidLogin},
		{name: "tampered cookie", state: "secret-1", cookie: "login-x", err: ErrInvalidLogin},
		{name: "provider error", state: "secret-1", cookie: "login-0", providerError: errProvider, err: errProvider},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newSigninFakes()
			service := newService(fakes)
			if _, err := service.StartLogin(); err != nil {
				t.Fatal(err)
			}
			fakes.at, fakes.providerError = now.Add(testCase.elapsed), testCase.providerError
			identity, err := service.FinishLogin(context.Background(), FinishLoginInput{Code: "code", State: testCase.state, LoginCookie: testCase.cookie})
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (identity.UserID != "u1" || fakes.lastExchange.CodeVerifier != "secret-3" || fakes.lastExchange.Nonce != "secret-2") {
				t.Fatalf("identity = %+v, exchange = %+v", identity, fakes.lastExchange)
			}
		})
	}
}

func issueSession(t *testing.T, fakes *signinFakes) (*Service, string) {
	t.Helper()
	service := newService(fakes)
	sealed, err := service.IssueSession(Identity{UserID: "u1", Email: "ana@example.com", IDToken: "id-token"})
	if err != nil {
		t.Fatal(err)
	}
	return service, sealed
}

func TestService_OpenSession_Cases(t *testing.T) {
	cases := []struct {
		name            string
		value           string
		elapsed         time.Duration
		isRevoked       bool
		revocationError error
		err             error
	}{
		{name: "round trip", value: "session-0"},
		{name: "expired", value: "session-0", elapsed: 8 * time.Hour, err: ErrSessionExpired},
		{name: "tampered", value: "session-x", err: ErrInvalidSession},
		{name: "revoked", value: "session-0", isRevoked: true, err: ErrSessionRevoked},
		{name: "store failure", value: "session-0", revocationError: errStore, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newSigninFakes()
			service, _ := issueSession(t, fakes)
			if testCase.isRevoked {
				fakes.revoked["secret-1"] = now.Add(time.Hour)
			}
			fakes.at, fakes.revocationError = now.Add(testCase.elapsed), testCase.revocationError
			session, err := service.OpenSession(context.Background(), testCase.value)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (session.CSRFToken != "secret-2" || session.UserID != "u1" || !session.ExpiresAt.Equal(now.Add(8*time.Hour))) {
				t.Fatalf("session = %+v", session)
			}
		})
	}
}

func TestService_RevokeSession_UntilExpiry(t *testing.T) {
	fakes := newSigninFakes()
	service := newService(fakes)
	session := Session{SessionID: "s1", ExpiresAt: now.Add(3 * time.Hour)}
	if err := service.RevokeSession(context.Background(), session); err != nil || !fakes.revoked["s1"].Equal(session.ExpiresAt) {
		t.Fatalf("error = %v, revoked = %v", err, fakes.revoked)
	}
	fakes.revocationError = errStore
	if err := service.RevokeSession(context.Background(), session); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_AuthenticateToken_Cases(t *testing.T) {
	cases := []struct {
		name          string
		token         string
		providerError error
		err           error
	}{
		{name: "empty", err: ErrInvalidToken},
		{name: "provider rejects", token: "t", providerError: errProvider, err: errProvider},
		{name: "valid", token: "t"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newSigninFakes()
			fakes.providerError = testCase.providerError
			identity, err := newService(fakes).AuthenticateToken(context.Background(), testCase.token)
			if !errors.Is(err, testCase.err) || (err != nil && !errors.Is(err, ErrInvalidToken)) {
				t.Fatalf("error = %v, want %v and %v", err, testCase.err, ErrInvalidToken)
			}
			if err == nil && identity.UserID != "u1" {
				t.Fatalf("identity = %+v", identity)
			}
		})
	}
}

func TestService_AuthenticateToken_ProviderUnavailable(t *testing.T) {
	fakes := newSigninFakes()
	fakes.providerError = ErrProviderUnavailable
	_, err := newService(fakes).AuthenticateToken(context.Background(), "t")
	if !errors.Is(err, ErrProviderUnavailable) || errors.Is(err, ErrInvalidToken) {
		t.Fatalf("error = %v, want only %v", err, ErrProviderUnavailable)
	}
}

func TestService_IssueSession_SecretFailure(t *testing.T) {
	fakes := newSigninFakes()
	fakes.secretError = errStore
	if _, err := newService(fakes).IssueSession(Identity{UserID: "u1"}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
	fakes.secretError, fakes.sealError = nil, errStore
	if _, err := newService(fakes).IssueSession(Identity{UserID: "u1"}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_BuildLogoutURL_Cases(t *testing.T) {
	fakes := newSigninFakes()
	service := newService(fakes)
	if logoutURL, err := service.BuildLogoutURL(Session{IDTokenHint: "hint"}); err != nil || logoutURL != "https://id.example.com/logout?hint=hint" {
		t.Fatalf("url = %s, error = %v", logoutURL, err)
	}
	fakes.providerError = ErrProviderUnavailable
	if _, err := service.BuildLogoutURL(Session{}); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatalf("error = %v, want %v", err, ErrProviderUnavailable)
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	service := newService(newSigninFakes())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := []func() error{
		func() error { _, err := service.FinishLogin(ctx, FinishLoginInput{}); return err },
		func() error { _, err := service.OpenSession(ctx, "session-0"); return err },
		func() error { return service.RevokeSession(ctx, Session{}) },
		func() error { _, err := service.AuthenticateToken(ctx, "t"); return err },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
}
