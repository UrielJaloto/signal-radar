package source

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const gitHubEvents = `[
{"id":"7","type":"PublicEvent","repo":{"name":"gopher/radar"},"payload":{},"created_at":"2026-03-14T09:00:07Z"},
{"id":"6","type":"PushEvent","repo":{"name":"golang/go"},"created_at":"2026-03-14T09:00:06Z"},
{"id":"5","type":"IssuesEvent","repo":{"name":"golang/go"},"payload":{"action":"closed","issue":{"title":"old","html_url":"https://github.com/golang/go/issues/1"}},"created_at":"2026-03-14T09:00:05Z"},
{"id":"4","type":"WatchEvent","actor":{"login":"gopher"},"repo":{"name":"twmb/franz-go"},"payload":{"action":"started"},"created_at":"2026-03-14T09:00:04Z"},
{"id":"3","type":"PullRequestEvent","repo":{"name":"golang/go"},"payload":{"action":"opened","pull_request":{"title":"net/http: faster","html_url":"https://github.com/golang/go/pull/3"}},"created_at":"2026-03-14T09:00:03Z"},
{"id":"2","type":"IssuesEvent","repo":{"name":"golang/go"},"payload":{"action":"opened","issue":{"title":"crash","html_url":"https://github.com/golang/go/issues/2"}},"created_at":"2026-03-14T09:00:02Z"},
{"id":"1","type":"ReleaseEvent","repo":{"name":"golang/go"},"payload":{"action":"published","release":{"name":"go1.27","html_url":"https://github.com/golang/go/releases/go1.27"}},"created_at":"2026-03-14T09:00:01Z"}
]`

type gitHubServer struct {
	mutex     sync.Mutex
	requests  []*http.Request
	status    int
	body      string
	remaining string
	reset     string
}

func (s *gitHubServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.requests = append(s.requests, request)
	writer.Header().Set("ETag", `"v1"`)
	writer.Header().Set("X-RateLimit-Remaining", s.remaining)
	writer.Header().Set("X-RateLimit-Reset", s.reset)
	if request.Header.Get("If-None-Match") == `"v1"` {
		writer.WriteHeader(http.StatusNotModified)
		return
	}
	writer.WriteHeader(s.status)
	fmt.Fprint(writer, s.body)
}

func (s *gitHubServer) countRequests() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.requests)
}

func startGitHub(t *testing.T, server *gitHubServer, token string) (*GitHubConnector, *fakeClock) {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	clock := newFakeClock()
	dependencies, _, _ := newDependencies(clock)
	return NewGitHubConnector(GitHubSettings{BaseURL: httpServer.URL, PollInterval: time.Minute, Token: token}, dependencies), clock
}

func TestGitHubConnector_Poll_EventTypes(t *testing.T) {
	connector, _ := startGitHub(t, &gitHubServer{status: http.StatusOK, body: gitHubEvents, remaining: "10"}, "")
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil {
		t.Fatalf("error = %v", err)
	}
	if len(items) != 5 || items[4].Text != "PublicEvent gopher/radar" {
		t.Fatalf("items = %+v", items)
	}
	wantTexts := []string{"ReleaseEvent golang/go: go1.27", "IssuesEvent golang/go: crash", "PullRequestEvent golang/go: net/http: faster", "WatchEvent twmb/franz-go"}
	for index, want := range wantTexts {
		if items[index].Text != want {
			t.Fatalf("item %d text = %q, want %q", index, items[index].Text, want)
		}
	}
	if items[0].URL != "https://github.com/golang/go/releases/go1.27" || items[3].URL != "https://github.com/twmb/franz-go" || items[3].AuthorHandle != "gopher" {
		t.Fatalf("items = %+v", items)
	}
}

func TestGitHubConnector_Poll_ETag(t *testing.T) {
	server := &gitHubServer{status: http.StatusOK, body: gitHubEvents, remaining: "10"}
	connector, _ := startGitHub(t, server, "")
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || len(items) != 0 {
		t.Fatalf("items = %d, error = %v", len(items), err)
	}
	if server.requests[1].Header.Get("If-None-Match") != `"v1"` {
		t.Fatalf("If-None-Match = %q", server.requests[1].Header.Get("If-None-Match"))
	}
}

func TestGitHubConnector_Poll_RateLimit(t *testing.T) {
	clockStart := newFakeClock().Now()
	server := &gitHubServer{status: http.StatusOK, body: "[]", remaining: "0", reset: strconv.FormatInt(clockStart.Add(time.Minute).Unix(), 10)}
	connector, clock := startGitHub(t, server, "")
	done := make(chan error, 1)
	go func() { done <- connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))) }()
	advanceUntil(t, clock, 0, func() bool { return clock.countWaiters() == 1 })
	clock.Advance(59 * time.Second)
	select {
	case <-done:
		t.Fatal("poll returned before the reset")
	default:
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestGitHubConnector_Poll_RateLimitEdges(t *testing.T) {
	server := &gitHubServer{status: http.StatusOK, body: "[]", remaining: "0", reset: "soon"}
	connector, _ := startGitHub(t, server, "")
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); err != nil {
		t.Fatalf("unparsable reset error = %v", err)
	}
	server.reset = "4102444800"
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := connector.poll(ctx, collectEmit(new([]ingestion.SourceItem))); err == nil {
		t.Fatal("canceled poll succeeded")
	}
}

func TestGitHubConnector_Poll_TokenHeader(t *testing.T) {
	withToken := &gitHubServer{status: http.StatusOK, body: "[]", remaining: "10"}
	connector, _ := startGitHub(t, withToken, "ghp_example")
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	if header := withToken.requests[0].Header.Get("Authorization"); header != "Bearer ghp_example" {
		t.Fatalf("authorization = %q", header)
	}
	anonymous := &gitHubServer{status: http.StatusOK, body: "[]", remaining: "10"}
	connector, _ = startGitHub(t, anonymous, "")
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	if header := anonymous.requests[0].Header.Get("Authorization"); header != "" {
		t.Fatalf("authorization = %q", header)
	}
}

func TestGitHubConnector_Poll_Errors(t *testing.T) {
	server := &gitHubServer{status: http.StatusInternalServerError, body: "oops", remaining: "10"}
	connector, _ := startGitHub(t, server, "")
	var failed *PollError
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("status error = %v", err)
	}
	server.status, server.body = http.StatusOK, `{"not":"a list"}`
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("shape error = %v", err)
	}
	server.body = gitHubEvents
	if err := connector.poll(context.Background(), func(context.Context, []ingestion.SourceItem) error { return errEmit }); !errors.Is(err, errEmit) {
		t.Fatalf("emit error = %v", err)
	}
	connector.requester.baseURL = "://bad"
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("bad url error = %v", err)
	}
}

func TestGitHubConnector_Stream_StopsOnEmitError(t *testing.T) {
	connector, _ := startGitHub(t, &gitHubServer{status: http.StatusOK, body: gitHubEvents, remaining: "10"}, "")
	err := connector.Stream(context.Background(), "ignored", func(context.Context, []ingestion.SourceItem) error { return errEmit })
	if !errors.Is(err, errEmit) || connector.Name() != "github" {
		t.Fatalf("error = %v", err)
	}
}
