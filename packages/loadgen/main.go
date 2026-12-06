package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"time"
)

const (
	exitFailure = 1
	exitUsage   = 2
	usage       = "usage: loadgen run | serve-jetstream | serve-classifier | seed-signals [flags]"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	os.Exit(dispatch(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func dispatch(ctx context.Context, arguments []string, output, errorOutput io.Writer) int {
	if len(arguments) == 0 {
		fmt.Fprintln(errorOutput, usage)
		return exitUsage
	}
	commands := map[string]func(context.Context, []string, io.Writer) error{
		"run": runCommand, "serve-jetstream": serveJetstream, "serve-classifier": serveClassifier, "seed-signals": seedCommand,
	}
	command, isKnown := commands[arguments[0]]
	if !isKnown {
		fmt.Fprintln(errorOutput, usage)
		return exitUsage
	}
	if err := command(ctx, arguments[1:], output); err != nil {
		fmt.Fprintln(errorOutput, err)
		return exitFailure
	}
	return 0
}

func loadAuthority(path string) (*x509.CertPool, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading the certificate authority: %w", err)
	}
	authority := x509.NewCertPool()
	if !authority.AppendCertsFromPEM(content) {
		return nil, errors.New("no certificate in the authority file")
	}
	return authority, nil
}

func serveTLS(ctx context.Context, address string, handler http.Handler, files [2]string) error {
	server := &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	go func() {
		<-ctx.Done()
		_ = server.Shutdown(context.WithoutCancel(ctx))
	}()
	if err := server.ListenAndServeTLS(files[0], files[1]); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func serveJetstream(ctx context.Context, arguments []string, _ io.Writer) error {
	flags := flag.NewFlagSet("serve-jetstream", flag.ContinueOnError)
	address := flags.String("addr", ":8443", "listen address")
	certificate := flags.String("cert", "", "TLS certificate file")
	key := flags.String("key", "", "TLS key file")
	profiling := flags.Bool("profiling", false, "serve net/http/pprof under /debug/pprof/")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	handler := NewJetstreamServer().Routes()
	if *profiling {
		handler = withProfiling(handler)
	}
	return serveTLS(ctx, *address, handler, [2]string{*certificate, *key})
}

func withProfiling(handler http.Handler) http.Handler {
	serveMux := http.NewServeMux()
	serveMux.HandleFunc("GET /debug/pprof/", pprof.Index)
	serveMux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	serveMux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	serveMux.Handle("/", handler)
	return serveMux
}

func serveClassifier(ctx context.Context, arguments []string, _ io.Writer) error {
	flags := flag.NewFlagSet("serve-classifier", flag.ContinueOnError)
	address := flags.String("addr", ":8081", "listen address")
	delay := flags.Duration("delay", 40*time.Millisecond, "fixed answer delay")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	server := &http.Server{Addr: *address, Handler: NewClassifierServer(*delay, time.Sleep), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = server.Shutdown(context.WithoutCancel(ctx))
	}()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func seedCommand(ctx context.Context, arguments []string, output io.Writer) error {
	flags := flag.NewFlagSet("seed-signals", flag.ContinueOnError)
	settings := SeedSettings{}
	flags.StringVar(&settings.DatabaseURL, "database", os.Getenv("RADAR_LOAD_DATABASE_URL"), "provisioning role connection URL")
	flags.StringVar(&settings.TenantID, "tenant", "", "tenant that owns the rows")
	flags.StringVar(&settings.WatchID, "watch", "", "watch the rows matched")
	flags.IntVar(&settings.Rows, "rows", 10_000_000, "rows to insert")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	inserted, err := Seed(ctx, settings)
	fmt.Fprintf(output, "inserted %d rows\n", inserted)
	return err
}
