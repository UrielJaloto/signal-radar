//go:build integration

package oidc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
)

const keycloakURL = "https://kubernetes.docker.internal:18443"

var environmentFolder = filepath.Join("..", "..", "..", "env")

func readEnvironmentSecret(t *testing.T, name string) string {
	t.Helper()
	if value, isSet := os.LookupEnv(name); isSet {
		return value
	}
	file, err := os.Open(filepath.Join(environmentFolder, ".env"))
	if err != nil {
		t.Fatalf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %v", err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if value, isFound := strings.CutPrefix(scanner.Text(), name+"="); isFound {
			return value
		}
	}
	t.Fatalf("env/.env has no %s", name)
	return ""
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 6)
	_, _ = rand.Read(raw)
	return hex.EncodeToString(raw)
}

type keycloakAdmin struct {
	t      *testing.T
	client *http.Client
	token  string
}

func (a keycloakAdmin) postForm(path string, form url.Values) map[string]any {
	a.t.Helper()
	response, err := a.client.PostForm(keycloakURL+path, form)
	if err != nil {
		a.t.Fatalf("POST %s: %v", path, err)
	}
	defer response.Body.Close()
	var decoded map[string]any
	_ = json.NewDecoder(response.Body).Decode(&decoded)
	if response.StatusCode != http.StatusOK {
		a.t.Fatalf("POST %s answered %d: %v", path, response.StatusCode, decoded)
	}
	return decoded
}

func (a keycloakAdmin) send(method, path string, body any) *http.Response {
	a.t.Helper()
	encoded, _ := json.Marshal(body)
	request, _ := http.NewRequestWithContext(context.Background(), method, keycloakURL+"/admin/realms/radar"+path, bytes.NewReader(encoded))
	request.Header.Set("Authorization", "Bearer "+a.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := a.client.Do(request)
	if err != nil {
		a.t.Fatalf("%s %s: %v", method, path, err)
	}
	response.Body.Close()
	return response
}

func (a keycloakAdmin) create(path string, body any) string {
	a.t.Helper()
	response := a.send(http.MethodPost, path, body)
	if response.StatusCode != http.StatusCreated {
		a.t.Fatalf("creating %s answered %d", path, response.StatusCode)
	}
	location := response.Header.Get("Location")
	created := location[strings.LastIndex(location, "/")+1:]
	a.t.Cleanup(func() { a.send(http.MethodDelete, path+"/"+created, nil) })
	return created
}

func newKeycloakAdmin(t *testing.T, client *http.Client) keycloakAdmin {
	t.Helper()
	admin := keycloakAdmin{t: t, client: client}
	answer := admin.postForm("/realms/master/protocol/openid-connect/token", url.Values{
		"grant_type": {"password"}, "client_id": {"admin-cli"},
		"username": {readEnvironmentSecret(t, "RADAR_KEYCLOAK_ADMIN_USERNAME")}, "password": {readEnvironmentSecret(t, "RADAR_KEYCLOAK_ADMIN_PASSWORD")},
	})
	admin.token, _ = answer["access_token"].(string)
	return admin
}

func TestProvider_Keycloak(t *testing.T) {
	tlsConfig, err := mtls.BuildClientConfig(mtls.TLSFiles{CAFile: filepath.Join(environmentFolder, "secrets", "tls", "keycloak", "ca.crt")})
	if err != nil {
		t.Fatalf("tls config: %v", err)
	}
	client := httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: requestTimeout, TLS: tlsConfig})
	admin := newKeycloakAdmin(t, client)
	suffix := randomSuffix(t)
	username, password, clientID := "radar-test-"+suffix, "Pw-"+randomSuffix(t)+"-x9", "radar-test-"+suffix
	userID := admin.create("/users", map[string]any{
		"username": username, "email": username + "@example.com", "emailVerified": true, "enabled": true, "firstName": "Radar", "lastName": "Test",
	})
	credential := map[string]any{"type": "password", "value": password, "temporary": false}
	if response := admin.send(http.MethodPut, "/users/"+userID+"/reset-password", credential); response.StatusCode != http.StatusNoContent {
		t.Fatalf("setting password answered %d", response.StatusCode)
	}
	admin.create("/clients", map[string]any{
		"clientId": clientID, "publicClient": true, "directAccessGrantsEnabled": true, "standardFlowEnabled": false,
		"protocolMappers": []map[string]any{{
			"name": "radar-api audience", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
			"config": map[string]string{"included.custom.audience": "radar-api", "access.token.claim": "true", "id.token.claim": "false"},
		}},
	})
	answer := admin.postForm("/realms/radar/protocol/openid-connect/token", url.Values{
		"grant_type": {"password"}, "client_id": {clientID}, "username": {username + "@example.com"}, "password": {password}, "scope": {"openid email"},
	})
	provider := NewProvider(ProviderSettings{IssuerURL: keycloakURL + "/realms/radar", ClientID: clientID, Audience: "radar-api", TLS: tlsConfig, Clock: clock.NewClock()})
	if err := provider.Open(t.Context()); err != nil {
		t.Fatalf("open: %v", err)
	}
	accessToken, _ := answer["access_token"].(string)
	identity, err := provider.VerifyAccessToken(t.Context(), accessToken)
	if err != nil || identity.Email != username+"@example.com" || !identity.IsEmailVerified || identity.UserID == "" {
		t.Fatalf("identity = %+v, error = %v", identity, err)
	}
	if logoutURL, err := provider.BuildLogoutURL("hint"); err != nil || !strings.HasPrefix(logoutURL, keycloakURL+"/realms/radar/protocol/openid-connect/logout?") {
		t.Fatalf("logout url = %q, error = %v", logoutURL, err)
	}
}
