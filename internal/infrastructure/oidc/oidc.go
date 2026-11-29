package oidc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/services/signin"
)

const (
	dependencyName = "oidc"
	expiryLeeway   = 30 * time.Second
	requestTimeout = 10 * time.Second
)

var (
	ErrNonceMismatch     = errors.New("id token nonce mismatch")
	ErrMissingIDToken    = errors.New("token response has no id token")
	ErrNoEndSessionPoint = errors.New("issuer has no end session endpoint")
)

type nowReader interface {
	Now() time.Time
}

type ProviderSettings struct {
	IssuerURL             string
	ClientID              string
	ClientSecret          string
	RedirectURL           string
	PostLogoutRedirectURL string
	Audience              string
	TLS                   *tls.Config
	Clock                 nowReader
}

type discovery struct {
	oauth          oauth2.Config
	idVerifier     *gooidc.IDTokenVerifier
	accessVerifier *gooidc.IDTokenVerifier
	endSession     string
}

type Provider struct {
	settings   ProviderSettings
	client     *http.Client
	discovered atomic.Pointer[discovery]
}

type identityClaims struct {
	Email           string `json:"email"`
	IsEmailVerified bool   `json:"email_verified"`
}

func NewProvider(settings ProviderSettings) *Provider {
	return &Provider{settings: settings, client: httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: requestTimeout, TLS: settings.TLS})}
}

func (p *Provider) Name() string {
	return dependencyName
}

func (p *Provider) Open(ctx context.Context) error {
	clientContext := gooidc.ClientContext(context.WithoutCancel(ctx), p.client)
	provider, err := gooidc.NewProvider(clientContext, p.settings.IssuerURL)
	if err != nil {
		return fmt.Errorf("discovering issuer: %w", err)
	}
	var metadata struct {
		EndSession string `json:"end_session_endpoint"`
	}
	_ = provider.Claims(&metadata)
	now := func() time.Time { return p.settings.Clock.Now().Add(-expiryLeeway) }
	p.discovered.Store(&discovery{
		oauth: oauth2.Config{
			ClientID: p.settings.ClientID, ClientSecret: p.settings.ClientSecret, RedirectURL: p.settings.RedirectURL,
			Endpoint: provider.Endpoint(), Scopes: []string{gooidc.ScopeOpenID, "email"},
		},
		idVerifier:     provider.VerifierContext(clientContext, &gooidc.Config{ClientID: p.settings.ClientID, Now: now}),
		accessVerifier: provider.VerifierContext(clientContext, &gooidc.Config{ClientID: p.settings.Audience, Now: now}),
		endSession:     metadata.EndSession,
	})
	return nil
}

func (p *Provider) Close(context.Context) error {
	return nil
}

func (p *Provider) loadDiscovery() (*discovery, error) {
	discovered := p.discovered.Load()
	if discovered == nil {
		return nil, signin.ErrProviderUnavailable
	}
	return discovered, nil
}

func (p *Provider) BuildAuthorizationURL(request signin.AuthorizationRequest) (string, error) {
	discovered, err := p.loadDiscovery()
	if err != nil {
		return "", err
	}
	return discovered.oauth.AuthCodeURL(request.State, gooidc.Nonce(request.Nonce), oauth2.S256ChallengeOption(request.CodeVerifier)), nil
}

func (p *Provider) ExchangeCode(ctx context.Context, exchange signin.CodeExchange) (signin.Identity, error) {
	discovered, err := p.loadDiscovery()
	if err != nil {
		return signin.Identity{}, err
	}
	clientContext := gooidc.ClientContext(ctx, p.client)
	token, err := discovered.oauth.Exchange(clientContext, exchange.Code, oauth2.VerifierOption(exchange.CodeVerifier))
	if err != nil {
		return signin.Identity{}, fmt.Errorf("exchanging code: %w", err)
	}
	rawIDToken, isPresent := token.Extra("id_token").(string)
	if !isPresent {
		return signin.Identity{}, ErrMissingIDToken
	}
	idToken, err := discovered.idVerifier.Verify(clientContext, rawIDToken)
	if err != nil {
		return signin.Identity{}, fmt.Errorf("verifying id token: %w", err)
	}
	if idToken.Nonce != exchange.Nonce {
		return signin.Identity{}, ErrNonceMismatch
	}
	identity, err := readIdentity(idToken)
	identity.IDToken = rawIDToken
	return identity, err
}

func (p *Provider) VerifyAccessToken(ctx context.Context, token string) (signin.Identity, error) {
	discovered, err := p.loadDiscovery()
	if err != nil {
		return signin.Identity{}, err
	}
	accessToken, err := discovered.accessVerifier.Verify(gooidc.ClientContext(ctx, p.client), token)
	if err != nil {
		return signin.Identity{}, fmt.Errorf("verifying access token: %w", err)
	}
	return readIdentity(accessToken)
}

func readIdentity(token *gooidc.IDToken) (signin.Identity, error) {
	var claims identityClaims
	if err := token.Claims(&claims); err != nil {
		return signin.Identity{}, fmt.Errorf("reading token claims: %w", err)
	}
	return signin.Identity{UserID: token.Subject, Email: claims.Email, IsEmailVerified: claims.IsEmailVerified}, nil
}

func (p *Provider) BuildLogoutURL(idTokenHint string) (string, error) {
	discovered, err := p.loadDiscovery()
	if err != nil {
		return "", err
	}
	logoutURL, err := url.Parse(discovered.endSession)
	if err != nil || discovered.endSession == "" {
		return "", fmt.Errorf("%w: %q", ErrNoEndSessionPoint, discovered.endSession)
	}
	query := logoutURL.Query()
	query.Set("id_token_hint", idTokenHint)
	query.Set("post_logout_redirect_uri", p.settings.PostLogoutRedirectURL)
	query.Set("client_id", p.settings.ClientID)
	logoutURL.RawQuery = query.Encode()
	return logoutURL.String(), nil
}
