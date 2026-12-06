package httpserver

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

const (
	defaultReadHeaderTimeout  = 5 * time.Second
	defaultReadTimeout        = 15 * time.Second
	defaultWriteTimeout       = 30 * time.Second
	defaultIdleTimeout        = 120 * time.Second
	defaultMaximumHeaderBytes = 64 << 10
)

type HTTPServerSettings struct {
	ReadHeaderTimeout  time.Duration
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	IdleTimeout        time.Duration
	MaximumHeaderBytes int
}

type afterWaiter interface {
	After(duration time.Duration) <-chan time.Time
}

type GRPCServer interface {
	Serve(listener net.Listener) error
	GracefulStop()
	Stop()
}

type GRPCRunner struct {
	waiter          afterWaiter
	shutdownTimeout time.Duration
}

func BuildDefaultHTTPServerSettings() HTTPServerSettings {
	return HTTPServerSettings{
		ReadHeaderTimeout: defaultReadHeaderTimeout, ReadTimeout: defaultReadTimeout, WriteTimeout: defaultWriteTimeout,
		IdleTimeout: defaultIdleTimeout, MaximumHeaderBytes: defaultMaximumHeaderBytes,
	}
}

func NewHTTPServer(address string, handler http.Handler, settings HTTPServerSettings) *http.Server {
	return &http.Server{
		Addr: address, Handler: handler,
		ReadHeaderTimeout: settings.ReadHeaderTimeout, ReadTimeout: settings.ReadTimeout,
		WriteTimeout: settings.WriteTimeout, IdleTimeout: settings.IdleTimeout, MaxHeaderBytes: settings.MaximumHeaderBytes,
	}
}

func RunHTTP(ctx context.Context, server *http.Server, shutdownTimeout time.Duration) error {
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}
	return serve(ctx, server, listener, shutdownTimeout)
}

func RunHTTPS(ctx context.Context, server *http.Server, tlsConfig *tls.Config, shutdownTimeout time.Duration) error {
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}
	return serve(ctx, server, tls.NewListener(listener, tlsConfig), shutdownTimeout)
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, shutdownTimeout time.Duration) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shutdownContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	shutdownError := server.Shutdown(shutdownContext)
	<-served
	return shutdownError
}

func NewGRPCRunner(waiter afterWaiter, shutdownTimeout time.Duration) GRPCRunner {
	return GRPCRunner{waiter: waiter, shutdownTimeout: shutdownTimeout}
}

func (r GRPCRunner) Run(ctx context.Context, server GRPCServer, listener net.Listener) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() { server.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-r.waiter.After(r.shutdownTimeout):
		server.Stop()
		<-stopped
	}
	return <-served
}

func (r GRPCRunner) ListenAndRun(ctx context.Context, server GRPCServer, address string) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	return r.Run(ctx, server, listener)
}

type HTTPComponentSettings struct {
	Name            string
	Server          *http.Server
	TLS             *tls.Config
	ShutdownTimeout time.Duration
}

type HTTPComponent struct {
	settings HTTPComponentSettings
}

func NewHTTPComponent(settings HTTPComponentSettings) HTTPComponent {
	return HTTPComponent{settings: settings}
}

func (c HTTPComponent) Name() string {
	return c.settings.Name
}

func (c HTTPComponent) Run(ctx context.Context) error {
	if c.settings.TLS == nil {
		return RunHTTP(ctx, c.settings.Server, c.settings.ShutdownTimeout)
	}
	return RunHTTPS(ctx, c.settings.Server, c.settings.TLS, c.settings.ShutdownTimeout)
}

type GRPCComponentSettings struct {
	Name    string
	Runner  GRPCRunner
	Server  GRPCServer
	Address string
}

type GRPCComponent struct {
	settings GRPCComponentSettings
}

func NewGRPCComponent(settings GRPCComponentSettings) GRPCComponent {
	return GRPCComponent{settings: settings}
}

func (c GRPCComponent) Name() string {
	return c.settings.Name
}

func (c GRPCComponent) Run(ctx context.Context) error {
	return c.settings.Runner.ListenAndRun(ctx, c.settings.Server, c.settings.Address)
}
