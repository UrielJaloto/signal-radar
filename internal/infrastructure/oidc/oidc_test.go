package oidc

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

var issuedAt = time.Date(2026, 3, 14, 9, 0, 0, 0, time.UTC)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time {
	return c.now
}

type testIssuer struct {
	server     *httptest.Server
	key        *rsa.PrivateKey
	mutex      sync.Mutex
	tokenReply map[string]any
	endSession string
	tokenForm  url.Values
}

func startIssuer(t *testing.T) *testIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	issuer := &testIssuer{key: key}
	issuer.server = httptest.NewTLSServer(http.HandlerFunc(issuer.serve))
	issuer.endSession = issuer.server.URL + "/logout"
	t.Cleanup(issuer.server.Close)
	return issuer
}

func (i *testIssuer) serve(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Content-Type", "application/json")
	i.mutex.Lock()
	defer i.mutex.Unlock()
	switch request.URL.Path {
	case "/.well-known/openid-configuration":
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"issuer": i.server.URL, "authorization_endpoint": i.server.URL + "/auth", "token_endpoint": i.server.URL + "/token",
			"jwks_uri": i.server.URL + "/certs", "end_session_endpoint": i.endSession, "id_token_signing_alg_values_supported": []string{"RS256"},
		})
	case "/certs":
		modulus := base64.RawURLEncoding.EncodeToString(i.key.N.Bytes())
		exponent := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(i.key.E)).Bytes())
		_ = json.NewEncoder(writer).Encode(map[string]any{"keys": []map[string]string{{"kty": "RSA", "kid": "k1", "alg": "RS256", "use": "sig", "n": modulus, "e": exponent}}})
	case "/token":
		_ = request.ParseForm()
		i.tokenForm = request.PostForm
		_ = json.NewEncoder(writer).Encode(i.tokenReply)
	default:
		http.NotFound(writer, request)
	}
}

func (i *testIssuer) sign(t *testing.T, claims map[string]any) string {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","kid":"k1","typ":"JWT"}`))
	body, _ := json.Marshal(claims)
	signed := header + "." + base64.RawURLEncoding.EncodeToString(body)
	digest := sha256.Sum256([]byte(signed))
	signature, err := rsa.SignPKCS1v15(rand.Reader, i.key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return signed + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func (i *testIssuer) claims(audience string, expiresIn time.Duration) map[string]any {
	return map[string]any{
		"iss": i.server.URL, "aud": audience, "sub": "user-1", "email": "ada@example.com", "email_verified": true,
		"iat": issuedAt.Add(-time.Hour).Unix(), "exp": issuedAt.Add(expiresIn).Unix(),
	}
}

func (i *testIssuer) replyWith(reply map[string]any) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	i.tokenReply = reply
}

func openProvider(t *testing.T, issuer *testIssuer) *Provider {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AddCert(issuer.server.Certificate())
	provider := NewProvider(ProviderSettings{
		IssuerURL: issuer.server.URL, ClientID: "radar-dashboard", ClientSecret: "client-secret", RedirectURL: "http://localhost:8080/auth/callback",
		PostLogoutRedirectURL: "http://localhost:8080", Audience: "radar-api", TLS: &tls.Config{RootCAs: roots}, Clock: fixedClock{now: issuedAt},
	})
	if err := provider.Open(t.Context()); err != nil {
		t.Fatalf("open: %v", err)
	}
	return provider
}

func TestProvider_VerifyAccessToken_Cases(t *testing.T) {
	issuer := startIssuer(t)
	provider := openProvider(t, issuer)
	wrongIssuer := issuer.claims("radar-api", time.Hour)
	wrongIssuer["iss"] = "https://elsewhere.example.com"
	valid := issuer.sign(t, issuer.claims("radar-api", time.Hour))
	cases := []struct {
		name    string
		token   string
		isValid bool
	}{
		{"valid", valid, true},
		{"wrong audience", issuer.sign(t, issuer.claims("radar-dashboard", time.Hour)), false},
		{"expired 31s", issuer.sign(t, issuer.claims("radar-api", -31*time.Second)), false},
		{"expired 29s", issuer.sign(t, issuer.claims("radar-api", -29*time.Second)), true},
		{"wrong issuer", issuer.sign(t, wrongIssuer), false},
		{"bad signature", valid[:len(valid)-4] + "AAAA", false},
	}
	for _, testCase := range cases {
		identity, err := provider.VerifyAccessToken(t.Context(), testCase.token)
		if testCase.isValid != (err == nil) || (testCase.isValid && (identity.UserID != "user-1" || identity.Email != "ada@example.com")) {
			t.Fatalf("%s: identity = %+v, error = %v", testCase.name, identity, err)
		}
	}
}

func TestProvider_VerifyAccessToken_EmailVerified(t *testing.T) {
	issuer := startIssuer(t)
	provider := openProvider(t, issuer)
	for _, verified := range []any{true, false, nil} {
		claims := issuer.claims("radar-api", time.Hour)
		claims["email_verified"] = verified
		if verified == nil {
			delete(claims, "email_verified")
		}
		identity, err := provider.VerifyAccessToken(t.Context(), issuer.sign(t, claims))
		if err != nil || identity.IsEmailVerified != (verified == true) {
			t.Fatalf("email_verified %v: identity = %+v, error = %v", verified, identity, err)
		}
	}
	claims := issuer.claims("radar-api", time.Hour)
	claims["email"] = 42
	if _, err := provider.VerifyAccessToken(t.Context(), issuer.sign(t, claims)); err == nil {
		t.Fatal("numeric email accepted")
	}
}

func TestProvider_ExchangeCode(t *testing.T) {
	issuer := startIssuer(t)
	provider := openProvider(t, issuer)
	claims := issuer.claims("radar-dashboard", time.Hour)
	claims["nonce"] = "n-1"
	idToken := issuer.sign(t, claims)
	issuer.replyWith(map[string]any{"access_token": "a", "token_type": "Bearer", "id_token": idToken})
	identity, err := provider.ExchangeCode(t.Context(), signin.CodeExchange{Code: "c-1", CodeVerifier: "v-1", Nonce: "n-1"})
	if err != nil || identity.UserID != "user-1" || identity.IDToken != idToken || !identity.IsEmailVerified {
		t.Fatalf("identity = %+v, error = %v", identity, err)
	}
	if issuer.tokenForm.Get("code") != "c-1" || issuer.tokenForm.Get("code_verifier") != "v-1" {
		t.Fatalf("token form = %v", issuer.tokenForm)
	}
}

func TestProvider_ExchangeCode_NonceMismatch(t *testing.T) {
	issuer := startIssuer(t)
	provider := openProvider(t, issuer)
	claims := issuer.claims("radar-dashboard", time.Hour)
	claims["nonce"] = "other"
	issuer.replyWith(map[string]any{"access_token": "a", "token_type": "Bearer", "id_token": issuer.sign(t, claims)})
	if _, err := provider.ExchangeCode(t.Context(), signin.CodeExchange{Code: "c", Nonce: "n-1"}); !errors.Is(err, ErrNonceMismatch) {
		t.Fatalf("error = %v", err)
	}
}

func TestProvider_ExchangeCode_Errors(t *testing.T) {
	issuer := startIssuer(t)
	provider := openProvider(t, issuer)
	issuer.replyWith(map[string]any{"access_token": "a", "token_type": "Bearer"})
	if _, err := provider.ExchangeCode(t.Context(), signin.CodeExchange{Code: "c"}); !errors.Is(err, ErrMissingIDToken) {
		t.Fatalf("missing id token error = %v", err)
	}
	issuer.replyWith(map[string]any{"access_token": "a", "token_type": "Bearer", "id_token": "not.a.token"})
	if _, err := provider.ExchangeCode(t.Context(), signin.CodeExchange{Code: "c"}); err == nil {
		t.Fatal("invalid id token accepted")
	}
	issuer.replyWith(map[string]any{"error": "invalid_grant"})
	if _, err := provider.ExchangeCode(t.Context(), signin.CodeExchange{Code: "c"}); err == nil {
		t.Fatal("rejected grant accepted")
	}
}

func TestProvider_BuildAuthorizationURL_PKCE(t *testing.T) {
	provider := openProvider(t, startIssuer(t))
	address, err := provider.BuildAuthorizationURL(signin.AuthorizationRequest{State: "s-1", Nonce: "n-1", CodeVerifier: "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"})
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	parsed, _ := url.Parse(address)
	query := parsed.Query()
	if query.Get("code_challenge") != "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM" || query.Get("code_challenge_method") != "S256" {
		t.Fatalf("query = %v", query)
	}
	if query.Get("state") != "s-1" || query.Get("nonce") != "n-1" || query.Get("scope") != "openid email" || query.Get("response_type") != "code" {
		t.Fatalf("query = %v", query)
	}
}

func TestProvider_BuildLogoutURL(t *testing.T) {
	issuer := startIssuer(t)
	provider := openProvider(t, issuer)
	address, err := provider.BuildLogoutURL("hint-1")
	if err != nil || !strings.HasPrefix(address, issuer.server.URL+"/logout?") {
		t.Fatalf("address = %q, error = %v", address, err)
	}
	parsed, _ := url.Parse(address)
	if query := parsed.Query(); query.Get("id_token_hint") != "hint-1" || query.Get("post_logout_redirect_uri") != "http://localhost:8080" || query.Get("client_id") != "radar-dashboard" {
		t.Fatalf("query = %v", query)
	}
	issuer.mutex.Lock()
	issuer.endSession = ""
	issuer.mutex.Unlock()
	withoutLogout := openProvider(t, issuer)
	if _, err := withoutLogout.BuildLogoutURL("hint"); !errors.Is(err, ErrNoEndSessionPoint) {
		t.Fatalf("error = %v", err)
	}
}

func TestProvider_BeforeDiscovery(t *testing.T) {
	provider := NewProvider(ProviderSettings{IssuerURL: "https://127.0.0.1:1/realms/radar", Clock: fixedClock{}})
	if provider.Name() != "oidc" || provider.Close(context.Background()) != nil {
		t.Fatal("lifecycle methods")
	}
	if _, err := provider.BuildAuthorizationURL(signin.AuthorizationRequest{}); !errors.Is(err, signin.ErrProviderUnavailable) {
		t.Fatalf("authorization error = %v", err)
	}
	if _, err := provider.ExchangeCode(t.Context(), signin.CodeExchange{}); !errors.Is(err, signin.ErrProviderUnavailable) {
		t.Fatalf("exchange error = %v", err)
	}
	if _, err := provider.VerifyAccessToken(t.Context(), "token"); !errors.Is(err, signin.ErrProviderUnavailable) {
		t.Fatalf("verify error = %v", err)
	}
	if _, err := provider.BuildLogoutURL("hint"); !errors.Is(err, signin.ErrProviderUnavailable) {
		t.Fatalf("logout error = %v", err)
	}
	if err := provider.Open(t.Context()); err == nil {
		t.Fatal("unreachable issuer opened")
	}
}
