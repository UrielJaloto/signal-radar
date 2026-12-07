package source

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const issuesPage = `[
{"number":11,"title":"Go backend engineer","body":"Remote, LATAM","html_url":"https://github.com/acme/jobs/issues/11","state":"open",
"created_at":"2026-03-01T10:00:00Z","updated_at":"2026-03-02T10:00:00Z","user":{"login":"recruiter"}},
{"number":12,"title":"Bump dependency","html_url":"https://github.com/acme/jobs/pull/12","state":"open","pull_request":{},
"created_at":"2026-03-01T11:00:00Z","updated_at":"2026-03-02T11:00:00Z"},
{"number":13,"title":"Platform engineer","body":"","html_url":"https://github.com/acme/jobs/issues/13","state":"open",
"created_at":"2026-03-01T12:00:00Z","updated_at":"2026-03-02T12:00:00Z","user":{"login":"lead"}}
]`

var jobsRepository = IssueRepository{Owner: "acme", Name: "jobs", Label: "go"}

func startIssues(t *testing.T, server *gitHubServer) (*IssueConnector, *fakeClock) {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	clock := newFakeClock()
	dependencies, _, _ := newDependencies(clock)
	settings := IssueSettings{BaseURL: httpServer.URL, PollInterval: time.Minute, Token: "ghp_example", Repositories: []IssueRepository{jobsRepository}}
	return NewIssueConnector(settings, dependencies), clock
}

func TestIssueConnector_Poll_SkipsPullRequests(t *testing.T) {
	server := &gitHubServer{status: http.StatusOK, body: issuesPage, remaining: "10"}
	connector, _ := startIssues(t, server)
	cursors := issueCursors{}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), cursors, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	newest := time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)
	first := ingestion.SourceItem{
		ExternalID: "acme/jobs#11", URL: "https://github.com/acme/jobs/issues/11", AuthorHandle: "recruiter",
		Text: "acme\nGo backend engineer\n\nRemote, LATAM", PublishedAt: time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC),
		Cursor:     `{"acme/jobs#go":"2026-03-02T10:00:00Z"}`,
		Attributes: map[string]string{signal.AttributeOrganization: "acme", signal.AttributeTitle: "Go backend engineer"},
	}
	if len(items) != 2 || !reflect.DeepEqual(items[0], first) || items[1].ExternalID != "acme/jobs#13" {
		t.Fatalf("items = %+v", items)
	}
	if !cursors[jobsRepository.key()].Equal(newest) || items[1].Cursor != `{"acme/jobs#go":"2026-03-02T12:00:00Z"}` {
		t.Fatalf("cursors = %v", cursors)
	}
	request := server.requests[0]
	if request.URL.Query().Get("labels") != "go" || request.URL.Query().Get("state") != "all" || request.URL.Query().Has("since") {
		t.Fatalf("query = %s", request.URL.RawQuery)
	}
	if request.Header.Get("Authorization") != "Bearer ghp_example" || connector.Name() != "issue" || connector.Source() != signal.SourceIssue {
		t.Fatalf("headers = %v", request.Header)
	}
}

func TestIssueConnector_Poll_SendsSinceAndSkipsSeen(t *testing.T) {
	server := &gitHubServer{status: http.StatusOK, body: issuesPage, remaining: "10"}
	connector, _ := startIssues(t, server)
	cursors := issueCursors{jobsRepository.key(): time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), cursors, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].ExternalID != "acme/jobs#13" {
		t.Fatalf("items = %+v", items)
	}
	if since := server.requests[0].URL.Query().Get("since"); since != "2026-03-02T10:00:00Z" {
		t.Fatalf("since = %q", since)
	}
}

func TestIssueConnector_Poll_ClosedIssueWithdraws(t *testing.T) {
	closed := `[{"number":11,"title":"Go backend engineer","state":"closed","created_at":"2026-03-01T10:00:00Z",
"updated_at":"2026-03-05T09:00:00Z","closed_at":"2026-03-05T09:00:00Z"}]`
	connector, _ := startIssues(t, &gitHubServer{status: http.StatusOK, body: closed, remaining: "10"})
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), issueCursors{}, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	want := ingestion.SourceItem{
		ExternalID: "acme/jobs#11", PublishedAt: time.Date(2026, 3, 5, 9, 0, 0, 0, time.UTC), IsWithdrawal: true,
		Cursor: `{"acme/jobs#go":"2026-03-05T09:00:00Z"}`,
	}
	if len(items) != 1 || !reflect.DeepEqual(items[0], want) {
		t.Fatalf("items = %+v", items)
	}
}

func TestIssueConnector_Poll_RateLimit(t *testing.T) {
	clockStart := newFakeClock().Now()
	server := &gitHubServer{status: http.StatusOK, body: "[]", remaining: "0", reset: strconv.FormatInt(clockStart.Add(time.Minute).Unix(), 10)}
	connector, clock := startIssues(t, server)
	done := make(chan error, 1)
	go func() {
		done <- connector.poll(context.Background(), issueCursors{}, collectEmit(new([]ingestion.SourceItem)))
	}()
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

func TestIssueConnector_Poll_Errors(t *testing.T) {
	server := &gitHubServer{status: http.StatusBadGateway, body: "down", remaining: "10"}
	connector, _ := startIssues(t, server)
	var failed *PollError
	if err := connector.poll(context.Background(), issueCursors{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("error = %v", err)
	}
	server.status, server.body = http.StatusOK, issuesPage
	emitFails := func(context.Context, []ingestion.SourceItem) error { return errEmit }
	if err := connector.poll(context.Background(), issueCursors{}, emitFails); !errors.Is(err, errEmit) {
		t.Fatalf("error = %v", err)
	}
}

func TestIssueConnector_Stream_ResumesFromCursor(t *testing.T) {
	server := &gitHubServer{status: http.StatusOK, body: issuesPage, remaining: "10"}
	connector, _ := startIssues(t, server)
	var items []ingestion.SourceItem
	stopAfterFirst := func(_ context.Context, batch []ingestion.SourceItem) error {
		items = append(items, batch...)
		return errEmit
	}
	if err := connector.Stream(context.Background(), `{"acme/jobs#go":"2026-03-02T10:00:00Z"}`, stopAfterFirst); !errors.Is(err, errEmit) {
		t.Fatalf("error = %v", err)
	}
	if len(items) != 1 || items[0].ExternalID != "acme/jobs#13" {
		t.Fatalf("items = %+v", items)
	}
	if cursors := parseIssueCursors("not json"); len(cursors) != 0 {
		t.Fatalf("cursors = %v", cursors)
	}
}
