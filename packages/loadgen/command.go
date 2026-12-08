package main

import (
	"context"
	"flag"
	"io"
	"os"
	"path/filepath"
	"time"
)

type runFlags struct {
	settings     RunSettings
	authority    string
	hookAddress  string
	stageMetrics string
	certificate  string
	key          string
}

func parseRunFlags(arguments []string) (runFlags, error) {
	parsed := runFlags{}
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.IntVar(&parsed.settings.Shape.Signals, "signals", 100_000, "posts to emit")
	flags.IntVar(&parsed.settings.Shape.Rate, "rate", 2_000, "posts per second")
	flags.IntVar(&parsed.settings.Shape.Tenants, "tenants", 50, "tenants to create")
	flags.IntVar(&parsed.settings.Shape.Watches, "watches", 20, "watches per tenant")
	flags.StringVar(&parsed.settings.Endpoints.PublicURL, "api", "http://localhost:8080", "public URL of radar-api")
	flags.StringVar(&parsed.settings.Endpoints.KeycloakURL, "keycloak", "https://kubernetes.docker.internal:18443", "Keycloak URL")
	flags.StringVar(&parsed.settings.Jetstream, "jetstream", "https://localhost:18445", "control URL of the fake Jetstream")
	flags.StringVar(&parsed.settings.HookURL, "hook-url", "https://host.docker.internal:8443/hook", "webhook URL the rules deliver to")
	flags.StringVar(&parsed.stageMetrics, "metrics", defaultStageMetrics, "comma separated <stage>=<metrics url> of the pipeline executables")
	flags.DurationVar(&parsed.settings.DrainBound, "drain", 10*time.Minute, "how long to wait for every expected row after emitting")
	flags.StringVar(&parsed.settings.JournalPath, "journal", filepath.Join(os.TempDir(), "radar-loadgen-tenants.json"), "file listing the tenants of the running load, cleaned up by the next run when a run dies")
	flags.DurationVar(&parsed.settings.StallBound, "stall", time.Minute, "fail when the index stops advancing for this long while rows are missing")
	flags.IntVar(&parsed.settings.SearchRate, "search-rate", 50, "searches per second while emitting, shared by every search client")
	flags.StringVar(&parsed.hookAddress, "hook-addr", ":8443", "listen address of the webhook receiver")
	flags.StringVar(&parsed.authority, "ca", "../../env/secrets/tls/loadgen/ca.crt", "certificate authority of the local stack")
	flags.StringVar(&parsed.certificate, "cert", "../../env/secrets/tls/loadgen/tls.crt", "TLS certificate of the webhook receiver")
	flags.StringVar(&parsed.key, "key", "../../env/secrets/tls/loadgen/tls.key", "TLS key of the webhook receiver")
	parsed.settings.Progress = os.Stderr
	err := flags.Parse(arguments)
	if err == nil {
		parsed.settings.StageMetrics, err = ParseStageEndpoints(parsed.stageMetrics)
	}
	parsed.settings.Endpoints.AdminUser = os.Getenv("RADAR_KEYCLOAK_ADMIN_USERNAME")
	parsed.settings.Endpoints.AdminPassword = os.Getenv("RADAR_KEYCLOAK_ADMIN_PASSWORD")
	return parsed, err
}

func runCommand(ctx context.Context, arguments []string, output io.Writer) error {
	parsed, err := parseRunFlags(arguments)
	if err != nil {
		return err
	}
	if parsed.settings.Endpoints.Authority, err = loadAuthority(parsed.authority); err != nil {
		return err
	}
	receiver := NewWebhookReceiver()
	receiverContext, stopReceiver := context.WithCancel(ctx)
	defer stopReceiver()
	go func() {
		_ = serveTLS(receiverContext, parsed.hookAddress, receiver, [2]string{parsed.certificate, parsed.key})
	}()
	report, err := Run(ctx, parsed.settings, receiver)
	if err != nil {
		return err
	}
	report.Write(output)
	return report.CorrectnessErr
}
