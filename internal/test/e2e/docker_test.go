//go:build integration

package e2e

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

const dockerSocket = "/var/run/docker.sock"

func dockerEngine() *http.Client {
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", dockerSocket)
	}
	return &http.Client{Transport: &http.Transport{DialContext: dial}, Timeout: 90 * time.Second}
}

func changeContainer(t *testing.T, container, action string) {
	t.Helper()
	response, err := dockerEngine().Post("http://docker/containers/"+container+"/"+action, "application/json", nil)
	if err != nil {
		t.Fatalf("docker engine on %s is not mounted, run the suite with -v %s:%s: %v", dockerSocket, dockerSocket, dockerSocket, err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent && response.StatusCode != http.StatusNotModified {
		t.Fatalf("%s %s: status %d", action, container, response.StatusCode)
	}
}

func pauseContainer(t *testing.T, container string) {
	t.Helper()
	changeContainer(t, container, "pause")
	t.Cleanup(func() { changeContainer(t, container, "unpause") })
}
