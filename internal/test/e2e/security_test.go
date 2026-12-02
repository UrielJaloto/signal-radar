//go:build integration

package e2e

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

const (
	redisContainer = "radar-redis-1"
	rateBurst      = 5
)

func TestE2E_TenantIsolation(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	owner, stranger := stack.NewTenant(t), stack.NewTenant(t)
	secretTerm, sentinel := uniqueTerm(stack, "owner"), uniqueTerm(stack, "stranger")
	watchID := owner.CreateWatch(t, secretTerm)
	rule := owner.CreateRule(t, watchID, stack.HookURL("isolation"))
	t.Run("foreign resources are not found", func(t *testing.T) {
		for _, path := range []string{"/v1/watches/" + watchID, "/v1/alert-rules/" + rule.ID, "/v1/alert-rules/" + rule.ID + "/deliveries"} {
			if status, body := stranger.Call(t, http.MethodGet, path, nil); status != http.StatusNotFound {
				t.Errorf("GET %s: %d %s, want 404", path, status, body)
			}
		}
		if status, body := stranger.SessionCall(t, http.MethodDelete, "/v1/api-keys/"+owner.KeyID, nil, stranger.CSRF); status != http.StatusNotFound {
			t.Errorf("revoke foreign key: %d %s, want 404", status, body)
		}
	})
	t.Run("foreign signals never reach search or live feed", func(t *testing.T) {
		stranger.CreateWatch(t, sentinel)
		feed := dialLive(t, stranger, &net.Dialer{})
		pause(testContext(t), matchPropagation)
		stack.Jetstream.PushPost("ownerauthor", "private "+secretTerm)
		owner.AwaitSignals(t, url.Values{"q": {secretTerm}}, 1, pipelineBound)
		stack.Jetstream.PushPost("strangerauthor", "public "+sentinel)
		ctx, cancel := context.WithTimeout(context.Background(), liveBound)
		defer cancel()
		for text := ""; !strings.Contains(text, sentinel); {
			var err error
			if text, err = readLiveText(ctx, feed); err != nil {
				t.Fatalf("stranger live feed: %v", err)
			}
			if strings.Contains(text, secretTerm) {
				t.Fatalf("stranger received the owner's signal %q", text)
			}
		}
		if leaked := stranger.SearchSignals(t, url.Values{"q": {secretTerm}}); len(leaked) != 0 {
			t.Fatalf("stranger search returned %d owner signals", len(leaked))
		}
	})
}

type auditEntry struct {
	ActorID    string `json:"actor_id"`
	Action     string `json:"action"`
	ResourceID string `json:"resource_id"`
	RequestID  string `json:"request_id"`
}

func TestE2E_APIKeyScopes(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	member := stack.SignIn(t)
	readID, readKey := member.IssueKey(t, "watches:read")
	writeID, writeKey := member.IssueKey(t, "watches:read", "watches:write")
	watch := map[string]any{"name": "scoped", "query": uniqueTerm(stack, "scope")}
	if status, body := member.CallWithKey(t, readKey, http.MethodPost, "/v1/watches", watch); status != http.StatusForbidden {
		t.Fatalf("read-only key created a watch: %d %s", status, body)
	}
	status, body := member.CallWithKey(t, writeKey, http.MethodPost, "/v1/watches", watch)
	if status != http.StatusCreated {
		t.Fatalf("write key: %d %s", status, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	decodeInto(t, body, &created)
	if status, body := member.SessionCall(t, http.MethodDelete, "/v1/api-keys/"+writeID, nil, member.CSRF); status != http.StatusNoContent {
		t.Fatalf("revoke: %d %s", status, body)
	}
	if status, _ := member.CallWithKey(t, writeKey, http.MethodGet, "/v1/watches", nil); status != http.StatusUnauthorized {
		t.Fatalf("revoked key on the next call: %d, want 401", status)
	}
	assertAudited(t, member, map[string]int{readID: 1, writeID: 2, created.ID: 1})
}

func assertAudited(t *testing.T, member *Tenant, expected map[string]int) {
	t.Helper()
	status, body := member.SessionCall(t, http.MethodGet, "/v1/audit?limit=100", nil, "")
	if status != http.StatusOK {
		t.Fatalf("audit: %d %s", status, body)
	}
	var page struct {
		Items []auditEntry `json:"items"`
	}
	decodeInto(t, body, &page)
	counts := map[string]int{}
	for _, entry := range page.Items {
		if entry.ActorID == "" || entry.RequestID == "" || entry.Action == "" {
			t.Errorf("audit entry without actor, action or request id: %+v", entry)
		}
		counts[entry.ResourceID]++
	}
	for resource, want := range expected {
		if counts[resource] < want {
			t.Errorf("resource %s has %d audit entries, want at least %d", resource, counts[resource], want)
		}
	}
}

func TestE2E_RateLimit(t *testing.T) {
	limits := map[string]map[string]string{"radar-api": {"RADAR_RATE_LIMIT_RPS": "1", "RADAR_RATE_LIMIT_BURST": strconv.Itoa(rateBurst)}}
	stack := newStack(t, StackOptions{Sources: "bluesky", Settings: limits})
	tenant := stack.NewTenant(t)
	t.Run("burst plus one is limited", func(t *testing.T) {
		assertLimited(t, tenant, rateBurst+1)
	})
	t.Run("local limit holds while redis is paused", func(t *testing.T) {
		pauseContainer(t, redisContainer)
		assertLimited(t, tenant, 4*rateBurst)
	})
}

func assertLimited(t *testing.T, tenant *Tenant, attempts int) {
	t.Helper()
	for attempt := range attempts {
		request := newJSONRequest(t, http.MethodGet, "/v1/watches", nil)
		request.Header.Set("Authorization", "ApiKey "+tenant.Key)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("attempt %d: %v", attempt+1, err)
		}
		_ = response.Body.Close()
		if response.StatusCode == http.StatusTooManyRequests {
			if response.Header.Get("Retry-After") == "" {
				t.Fatal("429 without Retry-After")
			}
			return
		}
	}
	t.Fatalf("%d requests against a burst of %d were never limited", attempts, rateBurst)
}
