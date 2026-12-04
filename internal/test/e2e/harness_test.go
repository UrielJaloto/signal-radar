//go:build integration

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	containerCommand = `docker run --rm --network radar_default -v /var/run/docker.sock:/var/run/docker.sock -v "$(pwd -W 2>/dev/null || pwd):/src" -w /src -e GOCOVERDIR=/src/cover/e2e golang:1.27 go test -race -tags integration ./internal/test/e2e/...`
	composeCommand   = "docker compose -f env/compose.yaml up -d --wait kafka postgres redis minio keycloak mailpit"
	receiverAddress  = "localhost:8443"
	apiAddress       = "127.0.0.1:8080"
	publicURL        = "http://localhost:8080"
	keycloakURL      = "https://kubernetes.docker.internal:18443"
	readinessBound   = 60 * time.Second
	stopBound        = 30 * time.Second
)

var executables = []string{"radar-provision", "radar-api", "radar-ingest", "radar-match", "radar-enrich", "radar-index", "radar-alert", "radar-archive"}

var dependencies = map[string]string{"kafka": "kafka:9093", "postgres": "postgres:5432", "redis": "redis:6379", "minio": "minio:9000", "keycloak": "kubernetes.docker.internal:18443"}

var suite struct {
	root         string
	binaries     string
	executables  string
	certificates certificateFiles
	receiver     *webhookReceiver
	secrets      map[string]string
}

func TestMain(m *testing.M) {
	os.Exit(runSuite(m))
}

func runSuite(m *testing.M) int {
	if err := prepareSuite(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(suite.binaries)
	defer suite.receiver.Close()
	return m.Run()
}

func prepareSuite() error {
	if runtime.GOOS != "linux" {
		return fmt.Errorf("the E2E suite runs inside the Linux golang container on the compose network: %s", containerCommand)
	}
	if err := checkDependencies(); err != nil {
		return err
	}
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		return err
	}
	suite.root = root
	if suite.binaries, err = os.MkdirTemp("", "radar-e2e-"); err != nil {
		return err
	}
	if suite.secrets, err = readEnvironmentFile(filepath.Join(root, "env", ".env")); err != nil {
		return fmt.Errorf("compose secrets missing, run terraform -chdir=env/terraform/secrets apply: %w", err)
	}
	if suite.certificates, err = generateCertificates(suite.binaries, filepath.Join(root, "env", "secrets", "tls", "radar-api", "ca.crt")); err != nil {
		return err
	}
	if err := buildExecutables(); err != nil {
		return err
	}
	suite.receiver, err = startWebhookReceiver(suite.certificates, receiverAddress)
	return err
}

func checkDependencies() error {
	for name, address := range dependencies {
		connection, err := net.DialTimeout("tcp", address, 3*time.Second)
		if err != nil {
			return fmt.Errorf("%s is not reachable at %s, run %s: %w", name, address, composeCommand, err)
		}
		_ = connection.Close()
	}
	return nil
}

func buildExecutables() error {
	if prebuilt := os.Getenv("RADAR_E2E_EXECUTABLES"); prebuilt != "" {
		suite.executables = prebuilt
		return nil
	}
	suite.executables = suite.binaries
	for _, name := range executables {
		command := exec.Command("go", "build", "-cover", "-coverpkg=github.com/UrielJaloto/signal-radar/...", "-o", filepath.Join(suite.executables, name), "./cmd/"+name)
		command.Dir = suite.root
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("building %s: %w\n%s", name, err, output)
		}
	}
	return nil
}

func readEnvironmentFile(path string) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	values := map[string]string{}
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if name, value, isPair := strings.Cut(scanner.Text(), "="); isPair && !strings.HasPrefix(name, "#") {
			values[name] = value
		}
	}
	return values, scanner.Err()
}

func tls12Listen(address string, config *tls.Config) (net.Listener, error) {
	return tls.Listen("tcp", address, config)
}

type StackOptions struct {
	Sources  string
	Settings map[string]map[string]string
}

type process struct {
	name     string
	command  *exec.Cmd
	output   *lockedBuffer
	probe    string
	exited   chan struct{}
	exitCode int
}

func (p *process) wait() {
	_ = p.command.Wait()
	p.exitCode = p.command.ProcessState.ExitCode()
	close(p.exited)
}

func (p *process) Signal(signal syscall.Signal) {
	_ = p.command.Process.Signal(signal)
}

func (p *process) AwaitExit(bound time.Duration) (int, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	select {
	case <-p.exited:
		return p.exitCode, true
	case <-ctx.Done():
		return 0, false
	}
}

type Stack struct {
	ID         string
	Jetstream  *jetstreamServer
	HackerNews *hackerNewsServer
	GitHub     *gitHubServer
	Feed       *feedServer
	Classifier *classifierServer
	Receiver   *webhookReceiver
	processes  []*process
	options    StackOptions
	t          *testing.T
}

func newStack(t *testing.T, options StackOptions) *Stack {
	t.Helper()
	stack := &Stack{ID: newRunID(t), Receiver: suite.receiver, options: options, t: t}
	clearRedisKeys(t)
	createDatabase(t, stack.databaseName())
	t.Cleanup(func() { deleteRunResources(t, stack) })
	stack.startFakes(t)
	stack.runProvision(t)
	for index, name := range executables[1:] {
		stack.start(t, name, fmt.Sprintf("127.0.0.1:%d", 19101+index), options)
	}
	t.Cleanup(stack.stop)
	stack.awaitReadiness(t)
	return stack
}

func newRunID(t *testing.T) string {
	t.Helper()
	suffix := make([]byte, 4)
	if _, err := rand.Read(suffix); err != nil {
		t.Fatalf("run id: %v", err)
	}
	return "e" + hex.EncodeToString(suffix)
}

func (s *Stack) databaseName() string { return "radar_" + s.ID }
func (s *Stack) topicPrefix() string  { return s.ID + "." }
func (s *Stack) bucketName() string   { return "radar-" + s.ID }

func (s *Stack) startFakes(t *testing.T) {
	s.Jetstream, s.HackerNews, s.GitHub = startJetstream(suite.certificates), startHackerNews(), startGitHub()
	s.Feed, s.Classifier = startFeed(suite.certificates), startClassifier()
	t.Cleanup(func() {
		for _, server := range []interface{ Close() }{s.Jetstream.server, s.HackerNews.server, s.GitHub.server, s.Feed.server, s.Classifier.server} {
			server.Close()
		}
	})
}

func (s *Stack) runProvision(t *testing.T) {
	t.Helper()
	command := exec.Command(filepath.Join(suite.executables, "radar-provision"))
	command.Env = s.environment(t, "radar-provision", "127.0.0.1:19100", StackOptions{})
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("radar-provision: %v\n%s", err, output)
	}
}

func (s *Stack) RunCommand(t *testing.T, options StackOptions, name string, arguments ...string) string {
	t.Helper()
	command := exec.Command(filepath.Join(suite.executables, name), arguments...)
	command.Env = s.environment(t, name, "127.0.0.1:19199", options)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", name, arguments, err, output)
	}
	return string(output)
}

func (s *Stack) start(t *testing.T, name, probe string, options StackOptions) {
	t.Helper()
	output := &lockedBuffer{}
	command := exec.Command(filepath.Join(suite.executables, name))
	command.Env, command.Stdout, command.Stderr = s.environment(t, name, probe, options), output, output
	if err := command.Start(); err != nil {
		t.Fatalf("starting %s: %v", name, err)
	}
	started := &process{name: name, command: command, output: output, probe: probe, exited: make(chan struct{})}
	go started.wait()
	s.processes = append(s.processes, started)
}

func (s *Stack) Process(name string) *process {
	for _, running := range s.processes {
		if running.name == name {
			return running
		}
	}
	return nil
}

func (s *Stack) Restart(t *testing.T, name string) {
	t.Helper()
	previous := s.Process(name)
	command := exec.Command(filepath.Join(suite.executables, name))
	command.Env, command.Stdout, command.Stderr = s.environment(t, name, previous.probe, s.options), previous.output, previous.output
	if err := command.Start(); err != nil {
		t.Fatalf("restarting %s: %v", name, err)
	}
	previous.command, previous.exited = command, make(chan struct{})
	go previous.wait()
	s.awaitProcess(t, previous)
}

func (s *Stack) stop() {
	var waiting sync.WaitGroup
	for _, running := range s.processes {
		waiting.Go(func() { stopProcess(running) })
	}
	waiting.Wait()
	if s.t.Failed() {
		for _, running := range s.processes {
			s.t.Logf("=== %s output\n%s", running.name, running.output.String())
		}
	}
}

func stopProcess(running *process) {
	running.Signal(syscall.SIGTERM)
	if _, hasExited := running.AwaitExit(stopBound); !hasExited {
		_ = running.command.Process.Kill()
		<-running.exited
	}
}

func (s *Stack) awaitReadiness(t *testing.T) {
	t.Helper()
	for _, running := range s.processes {
		s.awaitProcess(t, running)
	}
}

func (s *Stack) awaitProcess(t *testing.T, running *process) {
	t.Helper()
	eventually(t, readinessBound, running.name+" never became ready", func() bool {
		return readProbe(running.probe, "/readyz") == http.StatusOK
	})
}

func probeClient() *http.Client {
	return &http.Client{Transport: &http.Transport{TLSClientConfig: suite.certificates.clientConfig()}, Timeout: 2 * time.Second}
}

func readProbe(probe, path string) int {
	response, err := probeClient().Get("https://" + probe + path)
	if err != nil {
		return 0
	}
	_ = response.Body.Close()
	return response.StatusCode
}

func (s *Stack) environment(t *testing.T, name, probe string, options StackOptions) []string {
	t.Helper()
	secrets, err := readEnvironmentFile(filepath.Join(suite.root, "env", "secrets", "env", name+".env"))
	if err != nil {
		t.Fatalf("secrets of %s missing, run terraform -chdir=env/terraform/secrets apply: %v", name, err)
	}
	values := map[string]string{
		"RADAR_TLS_CA_FILE": suite.certificates.bundle, "RADAR_TLS_CERT_FILE": suite.certificates.cert, "RADAR_TLS_KEY_FILE": suite.certificates.key,
		"SSL_CERT_FILE": suite.certificates.bundle, "RADAR_PROBE_ADDR": probe, "RADAR_KAFKA_BROKERS": "kafka:9093",
		"RADAR_TOPIC_PREFIX": s.topicPrefix(), "RADAR_LOG_LEVEL": "debug", "RADAR_SHUTDOWN_TIMEOUT": "10s",
	}
	for key, value := range secrets {
		values[key] = value
	}
	for key, value := range s.executableSettings(name, options) {
		values[key] = value
	}
	for key, value := range options.Settings[name] {
		values[key] = value
	}
	environment := os.Environ()
	for key, value := range values {
		environment = append(environment, key+"="+value)
	}
	return environment
}

func (s *Stack) executableSettings(name string, options StackOptions) map[string]string {
	database := func(role string) string {
		return "postgres://" + role + "@postgres:5432/" + s.databaseName() + "?sslmode=verify-full"
	}
	sources := options.Sources
	if sources == "" {
		sources = "bluesky,hackernews,github,feed"
	}
	return map[string]map[string]string{
		"radar-provision": {"RADAR_ADMIN_DATABASE_URL": database("radar_provision"), "RADAR_MINIO_URL": "https://minio:9000", "RADAR_OBJECT_STORE_BUCKET": s.bucketName()},
		"radar-api": {
			"RADAR_HTTP_ADDR": apiAddress, "RADAR_PUBLIC_URL": publicURL, "RADAR_TRUSTED_PROXY_CIDRS": "127.0.0.1/32,::1/128", "RADAR_DATABASE_URL": database("radar_api"), "RADAR_REDIS_URL": "rediss://redis:6379",
			"RADAR_OIDC_ISSUER_URL": keycloakURL + "/realms/radar", "RADAR_QUERY_GRPC_TARGET": "localhost:19201",
			"RADAR_TREND_GRPC_TARGET": "localhost:19202", "RADAR_DELIVERY_GRPC_TARGET": "localhost:19203",
		},
		"radar-ingest": {
			"RADAR_REDIS_URL": "rediss://redis:6379", "RADAR_SOURCES": sources, "RADAR_JETSTREAM_URLS": s.Jetstream.URL(),
			"RADAR_HACKERNEWS_BASE_URL": s.HackerNews.server.URL, "RADAR_HACKERNEWS_POLL_INTERVAL": "5s",
			"RADAR_GITHUB_BASE_URL": s.GitHub.server.URL, "RADAR_GITHUB_POLL_INTERVAL": "10s",
			"RADAR_FEED_URLS": s.Feed.server.URL + "/feed.xml", "RADAR_FEED_POLL_INTERVAL": "1m",
		},
		"radar-match":   {"RADAR_REDIS_URL": "rediss://redis:6379", "RADAR_GRPC_ADDR": "127.0.0.1:19202"},
		"radar-enrich":  {"RADAR_REDIS_URL": "rediss://redis:6379", "RADAR_CLASSIFIER_URL": s.Classifier.URL(), "RADAR_CLASSIFIER_TIMEOUT": "5s", "RADAR_CLASSIFIER_ATTEMPTS": "3"},
		"radar-index":   {"RADAR_DATABASE_URL": database("radar_index"), "RADAR_GRPC_ADDR": "127.0.0.1:19201"},
		"radar-alert":   {"RADAR_DATABASE_URL": database("radar_alert"), "RADAR_GRPC_ADDR": "127.0.0.1:19203", "RADAR_WEBHOOK_CA_FILE": suite.certificates.authority, "RADAR_WEBHOOK_ALLOWED_CIDRS": "127.0.0.1/32,::1/128", "RADAR_DELIVERY_INTERVAL": "1s"},
		"radar-archive": {"RADAR_OBJECT_STORE_URL": "https://minio:9000", "RADAR_OBJECT_STORE_BUCKET": s.bucketName(), "AWS_SHARED_CREDENTIALS_FILE": filepath.Join(suite.root, "env", "secrets", "minio", "credentials"), "RADAR_ARCHIVE_FLUSH_INTERVAL": "1s"},
	}[name]
}

func (s *Stack) APIClient() *http.Client {
	return &http.Client{Timeout: 10 * time.Second}
}

func (s *Stack) HookURL(name string) string {
	return "https://" + receiverAddress + "/hooks/" + s.ID + "/" + name
}

func (s *Stack) HookPath(name string) string {
	return "/hooks/" + s.ID + "/" + name
}

type lockedBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

func eventually(t testing.TB, bound time.Duration, message string, condition func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	for !condition() {
		if pause(ctx, 200*time.Millisecond) != nil {
			t.Fatalf("%s within %s", message, bound)
		}
	}
}

func pause(ctx context.Context, duration time.Duration) error {
	waiting, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	<-waiting.Done()
	return ctx.Err()
}

func TestHarness_StackStarts(t *testing.T) {
	var prefix string
	t.Cleanup(func() {
		if topics := listTopics(t, prefix); len(topics) > 0 {
			t.Errorf("topics left behind: %v", topics)
		}
	})
	stack := newStack(t, StackOptions{})
	prefix = stack.topicPrefix()
	if len(listTopics(t, prefix)) == 0 {
		t.Fatal("provision created no topic for the run")
	}
}
