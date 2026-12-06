package httpserver

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
)

const shutdownTimeout = 5 * time.Second

func reserveAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}

func requireGoroutinesBack(t *testing.T, baseline int) {
	t.Helper()
	deadline := clock.NewClock().After(5 * time.Second)
	for runtime.NumGoroutine() > baseline {
		select {
		case <-deadline:
			t.Fatalf("goroutines = %d, baseline = %d", runtime.NumGoroutine(), baseline)
		case <-clock.NewClock().After(10 * time.Millisecond):
		}
	}
}

func getUntilServed(t *testing.T, client *http.Client, address string) *http.Response {
	t.Helper()
	for range 10_000 {
		response, err := client.Get(address)
		if err == nil {
			return response
		}
		runtime.Gosched()
	}
	t.Fatalf("server at %s never answered", address)
	return nil
}

func TestNewHTTPServer_AppliesSettings(t *testing.T) {
	server := NewHTTPServer(":8080", http.NotFoundHandler(), BuildDefaultHTTPServerSettings())
	if server.ReadHeaderTimeout != 5*time.Second || server.ReadTimeout != 15*time.Second || server.WriteTimeout != 30*time.Second || server.IdleTimeout != 120*time.Second || server.MaxHeaderBytes != 64<<10 {
		t.Fatalf("server = %+v", server)
	}
}

func TestRunHTTP_ShutsDownOnCancel(t *testing.T) {
	baseline := runtime.NumGoroutine()
	address := reserveAddress(t)
	entered, release := make(chan struct{}), make(chan struct{})
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/slow" {
			close(entered)
			<-release
		}
		writer.WriteHeader(http.StatusOK)
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		done <- RunHTTP(ctx, NewHTTPServer(address, handler, BuildDefaultHTTPServerSettings()), shutdownTimeout)
	}()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	getUntilServed(t, client, "http://"+address+"/").Body.Close()
	statuses := make(chan int)
	go func() {
		response, err := client.Get("http://" + address + "/slow")
		if err != nil {
			statuses <- 0
			return
		}
		response.Body.Close()
		statuses <- response.StatusCode
	}()
	<-entered
	cancel()
	close(release)
	if status, err := <-statuses, <-done; status != http.StatusOK || err != nil {
		t.Fatalf("status = %d, error = %v", status, err)
	}
	client.CloseIdleConnections()
	requireGoroutinesBack(t, baseline)
}

func TestRunHTTP_AddressInUse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	err = RunHTTP(context.Background(), NewHTTPServer(listener.Addr().String(), http.NotFoundHandler(), BuildDefaultHTTPServerSettings()), shutdownTimeout)
	var operation *net.OpError
	if !errors.As(err, &operation) || operation.Op != "listen" {
		t.Fatalf("error = %v, want a listen *net.OpError", err)
	}
	err = RunHTTPS(context.Background(), NewHTTPServer(listener.Addr().String(), http.NotFoundHandler(), BuildDefaultHTTPServerSettings()), &tls.Config{}, shutdownTimeout)
	if !errors.As(err, &operation) || operation.Op != "listen" {
		t.Fatalf("error = %v, want a listen *net.OpError", err)
	}
}

func TestRunHTTP_ServeFailure(t *testing.T) {
	server := NewHTTPServer(reserveAddress(t), http.NotFoundHandler(), BuildDefaultHTTPServerSettings())
	_ = server.Close()
	if err := RunHTTP(context.Background(), server, shutdownTimeout); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("error = %v, want %v", err, http.ErrServerClosed)
	}
}

func TestRunHTTPS_ServesTLS(t *testing.T) {
	baseline := runtime.NumGoroutine()
	reference := httptest.NewUnstartedServer(http.NotFoundHandler())
	reference.StartTLS()
	certificate, client := reference.TLS.Certificates[0], reference.Client()
	reference.Close()
	address := reserveAddress(t)
	handler := http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(writer, "ok") })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		done <- RunHTTPS(ctx, NewHTTPServer(address, handler, BuildDefaultHTTPServerSettings()), &tls.Config{Certificates: []tls.Certificate{certificate}}, shutdownTimeout)
	}()
	response := getUntilServed(t, client, "https://"+address+"/")
	response.Body.Close()
	cancel()
	if err := <-done; err != nil || response.StatusCode != http.StatusOK || response.TLS == nil {
		t.Fatalf("status = %d, error = %v", response.StatusCode, err)
	}
	client.CloseIdleConnections()
	requireGoroutinesBack(t, baseline)
}

type fakeClock struct {
	fire chan time.Time
}

func (c fakeClock) After(time.Duration) <-chan time.Time {
	return c.fire
}

type blockingServer struct {
	serving   chan struct{}
	stopped   chan struct{}
	isStopped bool
}

func (s *blockingServer) Serve(net.Listener) error {
	close(s.serving)
	<-s.stopped
	return nil
}

func (s *blockingServer) GracefulStop() {
	<-s.stopped
}

func (s *blockingServer) Stop() {
	s.isStopped = true
	close(s.stopped)
}

func TestGRPCRunner_Run_ForcesStopAfterTimeout(t *testing.T) {
	baseline := runtime.NumGoroutine()
	clock := fakeClock{fire: make(chan time.Time, 1)}
	server := &blockingServer{serving: make(chan struct{}), stopped: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- NewGRPCRunner(clock, shutdownTimeout).Run(ctx, server, nil) }()
	<-server.serving
	cancel()
	clock.fire <- time.Time{}
	if err := <-done; err != nil || !server.isStopped {
		t.Fatalf("error = %v, stopped = %t", err, server.isStopped)
	}
	requireGoroutinesBack(t, baseline)
}

type gracefulServer struct {
	stopped chan struct{}
}

func (s *gracefulServer) Serve(net.Listener) error {
	<-s.stopped
	return nil
}

func (s *gracefulServer) GracefulStop() {
	close(s.stopped)
}

func (s *gracefulServer) Stop() {}

func TestGRPCRunner_Run_GracefulStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := NewGRPCRunner(fakeClock{}, shutdownTimeout).Run(ctx, &gracefulServer{stopped: make(chan struct{})}, nil); err != nil {
		t.Fatalf("error = %v", err)
	}
}

type failingServer struct{}

var errServe = errors.New("serve failed")

func (failingServer) Serve(net.Listener) error { return errServe }
func (failingServer) GracefulStop()            {}
func (failingServer) Stop()                    {}

func TestGRPCRunner_Run_ServeFailure(t *testing.T) {
	if err := NewGRPCRunner(fakeClock{}, shutdownTimeout).Run(context.Background(), failingServer{}, nil); !errors.Is(err, errServe) {
		t.Fatalf("error = %v, want %v", err, errServe)
	}
}

func TestGRPCRunner_ListenAndRun_Cases(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := NewGRPCRunner(fakeClock{}, shutdownTimeout).ListenAndRun(ctx, &gracefulServer{stopped: make(chan struct{})}, "127.0.0.1:0"); err != nil {
		t.Fatalf("listen = %v", err)
	}
	if err := NewGRPCRunner(fakeClock{}, shutdownTimeout).ListenAndRun(ctx, failingServer{}, "256.0.0.1:1"); err == nil {
		t.Fatal("invalid address accepted")
	}
}

func TestHTTPComponent_RunsTheServerUnderItsName(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	component := NewHTTPComponent(HTTPComponentSettings{
		Name: "probe", Server: NewHTTPServer(listener.Addr().String(), http.NotFoundHandler(), BuildDefaultHTTPServerSettings()),
		TLS: &tls.Config{}, ShutdownTimeout: shutdownTimeout,
	})
	var operation *net.OpError
	if err := component.Run(context.Background()); component.Name() != "probe" || !errors.As(err, &operation) || operation.Op != "listen" {
		t.Fatalf("name = %q, error = %v", component.Name(), err)
	}
}

func TestHTTPComponent_WithoutTLSServesPlainHTTP(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	component := NewHTTPComponent(HTTPComponentSettings{Name: "http", Server: NewHTTPServer(listener.Addr().String(), http.NotFoundHandler(), BuildDefaultHTTPServerSettings()), ShutdownTimeout: shutdownTimeout})
	var operation *net.OpError
	if err := component.Run(context.Background()); !errors.As(err, &operation) || operation.Op != "listen" {
		t.Fatalf("error = %v", err)
	}
}

func TestGRPCComponent_ListensOnItsAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	component := NewGRPCComponent(GRPCComponentSettings{Name: "grpc", Runner: NewGRPCRunner(clock.NewClock(), shutdownTimeout), Address: listener.Addr().String()})
	if err := component.Run(context.Background()); component.Name() != "grpc" || err == nil {
		t.Fatalf("name = %q, error = %v", component.Name(), err)
	}
}
