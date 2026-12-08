package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"time"
)

var (
	loginForm   = regexp.MustCompile(`<form[^>]+action="([^"]+)"`)
	csrfPattern = regexp.MustCompile(`<meta name="csrf-token" content="([^"]+)">`)
	allScopes   = []string{"watches:read", "watches:write", "signals:read", "alerts:read", "alerts:write"}
)

type Endpoints struct {
	PublicURL     string
	KeycloakURL   string
	AdminUser     string
	AdminPassword string
	Authority     *x509.CertPool
}

type insecureCookieJar struct {
	inner http.CookieJar
}

func (j insecureCookieJar) SetCookies(address *url.URL, cookies []*http.Cookie) {
	for _, cookie := range cookies {
		cookie.Secure = false
	}
	j.inner.SetCookies(address, cookies)
}

func (j insecureCookieJar) Cookies(address *url.URL) []*http.Cookie {
	return j.inner.Cookies(address)
}

type forwardedTransport struct {
	base    http.RoundTripper
	address string
}

func (f forwardedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	forwarded := request.Clone(request.Context())
	forwarded.Header.Set("X-Forwarded-For", f.address)
	return f.base.RoundTrip(forwarded)
}

func newBrowser(endpoints Endpoints, sequence int) (*http.Client, error) {
	jar, err := cookiejar.New(nil)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: endpoints.Authority, MinVersion: tls.VersionTLS12}, MaxIdleConnsPerHost: idleAPIConns}
	address := fmt.Sprintf("10.200.%d.%d", sequence/250, 1+sequence%250)
	return &http.Client{Jar: insecureCookieJar{inner: jar}, Transport: forwardedTransport{base: transport, address: address}, Timeout: 30 * time.Second}, err
}

func readJSON(response *http.Response, err error, want int, into any) error {
	if err != nil {
		return err
	}
	body, err := readBody(response)
	if err != nil {
		return err
	}
	if response.StatusCode != want {
		return fmt.Errorf("%s %s: status %d: %s", response.Request.Method, response.Request.URL.Path, response.StatusCode, body)
	}
	if into == nil {
		return nil
	}
	return json.Unmarshal(body, into)
}

func adminToken(client *http.Client, endpoints Endpoints) (string, error) {
	form := url.Values{"grant_type": {"password"}, "client_id": {"admin-cli"}, "username": {endpoints.AdminUser}, "password": {endpoints.AdminPassword}}
	response, err := client.PostForm(endpoints.KeycloakURL+"/realms/master/protocol/openid-connect/token", form)
	var token struct {
		AccessToken string `json:"access_token"`
	}
	return token.AccessToken, readJSON(response, err, http.StatusOK, &token)
}

func createUser(client *http.Client, endpoints Endpoints, email, password string) error {
	token, err := adminToken(client, endpoints)
	if err != nil {
		return fmt.Errorf("keycloak admin token: %w", err)
	}
	body, err := json.Marshal(map[string]any{
		"username": email, "email": email, "enabled": true, "emailVerified": true, "firstName": "Load", "lastName": "Tenant",
		"credentials": []map[string]any{{"type": "password", "value": password, "temporary": false}},
	})
	if err != nil {
		return fmt.Errorf("encoding user: %w", err)
	}
	request, err := http.NewRequest(http.MethodPost, endpoints.KeycloakURL+"/admin/realms/radar/users", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("keycloak user request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	return readJSON(response, err, http.StatusCreated, nil)
}

func signIn(browser *http.Client, endpoints Endpoints, email, password string) (string, error) {
	page, err := browser.Get(endpoints.PublicURL + "/auth/login")
	if err != nil {
		return "", err
	}
	content, err := readBody(page)
	if err != nil {
		return "", err
	}
	form := loginForm.FindSubmatch(content)
	if form == nil {
		return "", errors.New("keycloak login form missing")
	}
	dashboard, err := browser.PostForm(html.UnescapeString(string(form[1])), url.Values{"username": {email}, "password": {password}, "credentialId": {""}})
	if err != nil {
		return "", err
	}
	body, err := readBody(dashboard)
	if err != nil {
		return "", err
	}
	csrf := csrfPattern.FindSubmatch(body)
	if csrf == nil {
		return "", fmt.Errorf("dashboard without csrf token: status %d", dashboard.StatusCode)
	}
	return string(csrf[1]), nil
}

func readBody(response *http.Response) ([]byte, error) {
	body, err := io.ReadAll(response.Body)
	closeErr := response.Body.Close()
	if err := errors.Join(err, closeErr); err != nil {
		return nil, fmt.Errorf("reading %s %s: %w", response.Request.Method, response.Request.URL.Path, err)
	}
	return body, nil
}
