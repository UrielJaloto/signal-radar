//go:build integration

package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const leakedValue = "debug-7f3a9c"

var requiredNames = []string{"RADAR_DATABASE_URL", "RADAR_KAFKA_BROKERS", "RADAR_REDIS_URL", "RADAR_OIDC_ISSUER_URL", "RADAR_PUBLIC_URL", "RADAR_QUERY_GRPC_TARGET", "RADAR_SESSION_KEY", "RADAR_TLS_CA_FILE"}

var coverageDirectory = os.Getenv("RADAR_COVER_DIR")

func buildArguments(binary string) []string {
	if coverageDirectory == "" {
		return []string{"build", "-o", binary, "."}
	}
	return []string{"build", "-cover", "-coverpkg=github.com/UrielJaloto/signal-radar/...", "-o", binary, "."}
}

func withCoverage(environment ...string) []string {
	if coverageDirectory == "" {
		return environment
	}
	return append(environment, "GOCOVERDIR="+coverageDirectory)
}

func buildBinary(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "radar-api.exe")
	if output, err := exec.Command("go", buildArguments(binary)...).CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, output)
	}
	return binary
}

func TestMain_ExitsOnInvalidConfiguration(t *testing.T) {
	command := exec.Command(buildBinary(t))
	command.Env = withCoverage("RADAR_LOG_LEVEL=" + leakedValue)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	var exit *exec.ExitError
	if err := command.Run(); !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("run = %v, stderr %s", err, stderr.String())
	}
	for _, name := range append(requiredNames, "RADAR_LOG_LEVEL") {
		if !strings.Contains(stderr.String(), name) {
			t.Fatalf("%s missing from %s", name, stderr.String())
		}
	}
	if strings.Contains(stderr.String(), leakedValue) {
		t.Fatalf("value printed: %s", stderr.String())
	}
}
