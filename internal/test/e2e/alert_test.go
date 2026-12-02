//go:build integration

package e2e

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"
)

const retryBound = 60 * time.Second

func verifySignature(t *testing.T, secret string, hook receivedHook) {
	t.Helper()
	header := hook.Header.Get("Radar-Signature")
	timestamp, signature, isPair := strings.Cut(header, ",")
	if !isPair || !strings.HasPrefix(timestamp, "t=") || !strings.HasPrefix(signature, "v1=") {
		t.Fatalf("malformed signature header %q", header)
	}
	authenticator := hmac.New(sha256.New, []byte(secret))
	authenticator.Write([]byte(strings.TrimPrefix(timestamp, "t=") + "."))
	authenticator.Write(hook.Body)
	expected := hex.EncodeToString(authenticator.Sum(nil))
	if !hmac.Equal([]byte(expected), []byte(strings.TrimPrefix(signature, "v1="))) {
		t.Fatalf("signature %q does not verify with the rule secret", header)
	}
}

func TestE2E_WebhookDelivery(t *testing.T) {
	stack := newStack(t, StackOptions{Sources: "bluesky"})
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, "hook")
	watchID := tenant.CreateWatch(t, term)
	t.Run("private destination is refused at creation", func(t *testing.T) {
		status, body := tenant.Call(t, http.MethodPost, "/v1/alert-rules", map[string]any{"watch_id": watchID, "kind": "match", "destination": "https://10.20.30.40/hook", "filters": map[string]any{}})
		if status != http.StatusUnprocessableEntity {
			t.Fatalf("private destination: %d %s, want 422", status, body)
		}
	})
	t.Run("failing receiver gets retries with one delivery id", func(t *testing.T) {
		path := stack.HookPath("retry")
		stack.Receiver.RespondWith(path, http.StatusInternalServerError, http.StatusInternalServerError, http.StatusNoContent)
		rule := tenant.CreateRule(t, watchID, stack.HookURL("retry"))
		pause(testContext(t), matchPropagation)
		stack.Jetstream.PushPost("hookauthor", "deliver "+term)
		t.Cleanup(func() {
			if t.Failed() {
				_, deliveries := tenant.Call(t, http.MethodGet, "/v1/alert-rules/"+rule.ID+"/deliveries", nil)
				t.Logf("received %d attempts; deliveries: %s", len(stack.Receiver.Requests(path)), deliveries)
			}
		})
		eventually(t, retryBound, "third delivery attempt never arrived", func() bool { return len(stack.Receiver.Requests(path)) >= 3 })
		hooks := stack.Receiver.Requests(path)
		if len(hooks) != 3 {
			t.Fatalf("received %d attempts, want 3", len(hooks))
		}
		deliveryID := hooks[0].Header.Get("Radar-Delivery-ID")
		for index, hook := range hooks {
			verifySignature(t, rule.Secret, hook)
			if got := hook.Header.Get("Radar-Delivery-ID"); got == "" || got != deliveryID {
				t.Errorf("attempt %d delivery id = %q, want %q", index+1, got, deliveryID)
			}
		}
	})
}
