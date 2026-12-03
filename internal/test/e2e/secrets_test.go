//go:build integration

package e2e

import (
	"net/url"
	"path/filepath"
	"strings"
	"testing"
)

var secretMarkers = []string{"PASSWORD", "SECRET", "TOKEN", "_KEY"}

func TestE2E_NoSecretInLogs(t *testing.T) {
	stack := newStack(t, StackOptions{})
	tenant := stack.NewTenant(t)
	term := uniqueTerm(stack, "secret")
	tenant.CreateWatch(t, term)
	pause(testContext(t), matchPropagation)
	stack.Jetstream.PushPost("secretauthor", "bluesky launch "+term)
	tenant.AwaitSignals(t, url.Values{"q": {term}}, 1, pipelineBound)
	for _, running := range stack.processes {
		output := running.output.String()
		for name, value := range secretValues(t, running.name) {
			if strings.Contains(output, value) {
				t.Errorf("%s logged the value of %s", running.name, name)
			}
		}
	}
}

func secretValues(t *testing.T, executable string) map[string]string {
	t.Helper()
	settings, err := readEnvironmentFile(filepath.Join(suite.root, "env", "secrets", "env", executable+".env"))
	if err != nil {
		t.Fatalf("reading the secrets of %s: %v", executable, err)
	}
	secrets := map[string]string{}
	for name, value := range settings {
		if isSecretSetting(name) && len(value) >= 8 {
			secrets[name] = value
		}
	}
	return secrets
}

func isSecretSetting(name string) bool {
	if strings.HasSuffix(name, "_FILE") {
		return false
	}
	for _, marker := range secretMarkers {
		if strings.Contains(name, marker) {
			return true
		}
	}
	return false
}
