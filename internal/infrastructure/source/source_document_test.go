package source

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	rssFeed = `<?xml version="1.0"?><rss version="2.0"><channel><title>Go blog</title>
<item><title>Go 1.27</title><link>https://go.dev/blog/go1.27</link><guid>go1.27</guid><author>gopher</author>
<description>&lt;p&gt;Released &amp;amp; ready&lt;/p&gt;</description><pubDate>Sat, 14 Mar 2026 09:00:00 +0000</pubDate></item>
<item><title>No guid</title><link>https://go.dev/blog/no-guid</link><description>plain</description></item>
</channel></rss>`
	atomFeed = `<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"><title>Kafka</title>
<entry><title>KIP-1</title><id>urn:kip:1</id><link href="https://kafka.apache.org/kip-1"/><author><name>kafka</name></author>
<content>&lt;b&gt;Raft&lt;/b&gt; everywhere</content><updated>2026-03-14T10:00:00Z</updated></entry>
</feed>`
)

type feedServer struct {
	mutex    sync.Mutex
	body     string
	status   int
	location string
	requests []*http.Request
}

func (s *feedServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.requests = append(s.requests, request)
	if request.Header.Get("If-None-Match") == `"feed-v1"` {
		writer.WriteHeader(http.StatusNotModified)
		return
	}
	if s.location != "" {
		http.Redirect(writer, request, s.location, s.status)
		return
	}
	writer.Header().Set("ETag", `"feed-v1"`)
	writer.Header().Set("Last-Modified", "Sat, 14 Mar 2026 09:00:00 GMT")
	writer.WriteHeader(s.status)
	fmt.Fprint(writer, s.body)
}

func (s *feedServer) countRequests() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.requests)
}

type memorySeen struct {
	mutex     sync.Mutex
	seen      map[string]bool
	listError error
	saveError error
}

func (s *memorySeen) ListSeen(_ context.Context, fingerprints []string) (map[string]bool, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	found := map[string]bool{}
	for _, fingerprint := range fingerprints {
		found[fingerprint] = s.seen[fingerprint]
	}
	return found, s.listError
}

func (s *memorySeen) RecordSeen(_ context.Context, fingerprints []string) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, fingerprint := range fingerprints {
		s.seen[fingerprint] = true
	}
	return s.saveError
}

func startFeeds(t *testing.T, servers ...*feedServer) (*DocumentConnector, *memorySeen, *fakeClock) {
	t.Helper()
	pool := x509.NewCertPool()
	var urls []string
	for _, server := range servers {
		httpServer := httptest.NewTLSServer(server)
		t.Cleanup(httpServer.Close)
		pool.AddCert(httpServer.Certificate())
		urls = append(urls, httpServer.URL)
	}
	clock := newFakeClock()
	dependencies, _, _ := newDependencies(clock)
	dependencies.Client = httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: 5 * time.Second, TLS: &tls.Config{RootCAs: pool}, FollowsRedirects: true})
	seen := &memorySeen{seen: map[string]bool{}}
	settings := DocumentSettings{PollInterval: time.Hour, FeedPollInterval: time.Minute, Concurrency: 4, Seeds: map[string][]string{target.FormatRSS: urls}}
	return NewDocumentConnectors(settings, dependencies, seen, newMemoryHistory())[0], seen, clock
}

func TestRSSFormat_ParseItems_RSSAndAtom(t *testing.T) {
	connector, _, clock := startFeeds(t, &feedServer{body: rssFeed, status: http.StatusOK}, &feedServer{body: atomFeed, status: http.StatusOK})
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil {
		t.Fatalf("error = %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("items = %+v", items)
	}
	first := ingestion.SourceItem{
		ExternalID: "go1.27", URL: "https://go.dev/blog/go1.27", AuthorHandle: "gopher", Text: "Go 1.27\n\nReleased & ready",
		PublishedAt: time.Date(2026, 3, 14, 9, 0, 0, 0, time.UTC),
	}
	if !reflect.DeepEqual(items[0], first) {
		t.Fatalf("rss item = %+v, want %+v", items[0], first)
	}
	if items[1].ExternalID != "https://go.dev/blog/no-guid" || !items[1].PublishedAt.Equal(clock.Now()) {
		t.Fatalf("fallback item = %+v", items[1])
	}
	atom := items[2]
	if atom.ExternalID != "urn:kip:1" || atom.URL != "https://kafka.apache.org/kip-1" || atom.Text != "KIP-1\n\nRaft everywhere" || atom.AuthorHandle != "kafka" {
		t.Fatalf("atom item = %+v", atom)
	}
}

func TestDocumentConnector_Poll_SkipsSeen(t *testing.T) {
	server := &feedServer{body: rssFeed, status: http.StatusOK}
	connector, seen, _ := startFeeds(t, server)
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	connector.states.validators = map[string]documentValidators{}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || len(items) != 0 {
		t.Fatalf("second poll items = %d, error = %v", len(items), err)
	}
	if len(seen.seen) != 2 {
		t.Fatalf("seen = %v", seen.seen)
	}
}

func TestDocumentConnector_Poll_EmitFailsLeavesUnseen(t *testing.T) {
	connector, seen, _ := startFeeds(t, &feedServer{body: rssFeed, status: http.StatusOK})
	calls := 0
	failSecond := func(_ context.Context, batch []ingestion.SourceItem) error {
		calls++
		if calls == 2 {
			return errEmit
		}
		return nil
	}
	if err := connector.poll(context.Background(), failSecond); !errors.Is(err, errEmit) || len(seen.seen) != 1 {
		t.Fatalf("error = %v, seen = %d", err, len(seen.seen))
	}
	connector.states.validators = map[string]documentValidators{}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || len(items) != 1 || items[0].ExternalID != "https://go.dev/blog/no-guid" {
		t.Fatalf("retry items = %+v, error = %v", items, err)
	}
}

func TestDocumentConnector_Poll_ConditionalHeaders(t *testing.T) {
	server := &feedServer{body: rssFeed, status: http.StatusOK}
	connector, _, _ := startFeeds(t, server)
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || len(items) != 0 {
		t.Fatalf("items = %d, error = %v", len(items), err)
	}
	second := server.requests[1]
	if second.Header.Get("If-None-Match") != `"feed-v1"` || second.Header.Get("If-Modified-Since") == "" {
		t.Fatalf("headers = %v", second.Header)
	}
}

func TestDocumentConnector_Poll_RedirectToHTTP(t *testing.T) {
	plain := httptest.NewServer(&feedServer{body: rssFeed, status: http.StatusOK})
	t.Cleanup(plain.Close)
	connector, _, _ := startFeeds(t, &feedServer{location: plain.URL, status: http.StatusFound})
	var items []ingestion.SourceItem
	var failed *PollError
	if err := connector.poll(context.Background(), collectEmit(&items)); !errors.As(err, &failed) || !errors.Is(err, httpclient.ErrRedirectRefused) || len(items) != 0 {
		t.Fatalf("error = %v, items = %d", err, len(items))
	}
}

func TestDocumentConnector_Poll_BodyLimit(t *testing.T) {
	connector, _, _ := startFeeds(t, &feedServer{body: "<rss>" + strings.Repeat("x", 6<<20) + "</rss>", status: http.StatusOK})
	var items []ingestion.SourceItem
	var failed *PollError
	if err := connector.poll(context.Background(), collectEmit(&items)); !errors.As(err, &failed) || !errors.Is(err, httpclient.ErrBodyTooLarge) || len(items) != 0 {
		t.Fatalf("error = %v, items = %d", err, len(items))
	}
}

func TestDocumentConnector_Poll_SkipsAfterFiveFailures(t *testing.T) {
	server := &feedServer{body: "oops", status: http.StatusInternalServerError}
	connector, _, clock := startFeeds(t, server)
	for range 5 {
		_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	}
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); err != nil || server.countRequests() != 5 {
		t.Fatalf("error = %v, requests = %d", err, server.countRequests())
	}
	clock.Advance(59 * time.Minute)
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	if server.countRequests() != 5 {
		t.Fatalf("fetched before the hour: %d", server.countRequests())
	}
	clock.Advance(time.Minute)
	server.status, server.body = http.StatusOK, rssFeed
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || server.countRequests() != 6 || len(items) != 2 {
		t.Fatalf("after the hour: requests = %d, items = %d, error = %v", server.countRequests(), len(items), err)
	}
}

func TestRSSFormat_ParseItems_InvalidDocuments(t *testing.T) {
	var failed *PollError
	for _, body := range []string{"<rss><channel>", `<html><body>not a feed</body></html>`} {
		connector, _, _ := startFeeds(t, &feedServer{body: body, status: http.StatusOK})
		if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
			t.Fatalf("body %q: error = %v", body, err)
		}
	}
}

func TestDocumentConnector_Poll_SeenStoreErrors(t *testing.T) {
	connector, seen, _ := startFeeds(t, &feedServer{body: rssFeed, status: http.StatusOK})
	var failed *PollError
	seen.listError = errEmit
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("list error = %v", err)
	}
	seen.listError, seen.saveError = nil, errEmit
	connector.states.validators = map[string]documentValidators{}
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("save error = %v", err)
	}
}

func TestDocumentConnector_Stream_StopsOnEmitError(t *testing.T) {
	connector, _, _ := startFeeds(t, &feedServer{body: rssFeed, status: http.StatusOK})
	connector.ReplaceTargets(append(slices.Clone(*connector.targets.Load()), "://bad"))
	err := connector.Stream(context.Background(), "ignored", func(context.Context, []ingestion.SourceItem) error { return errEmit })
	if !errors.Is(err, errEmit) || connector.Name() != target.FormatRSS || connector.Source() != signal.SourceFeed {
		t.Fatalf("error = %v", err)
	}
}

func TestPoller_PollEvery_ContinuesAfterError(t *testing.T) {
	clock := newFakeClock()
	failures := &recordingFailures{}
	var logs strings.Builder
	poller := poller{source: "feed", clock: clock, interval: time.Minute, failures: failures, logger: slog.New(slog.NewTextHandler(&logs, nil))}
	calls := 0
	done := make(chan error, 1)
	go func() {
		done <- poller.PollEvery(context.Background(), func(context.Context) error {
			calls++
			if calls == 1 {
				return &PollError{Source: "feed", Cause: errEmit}
			}
			return errEmit
		})
	}()
	advanceUntil(t, clock, 0, func() bool {
		clock.mutex.Lock()
		defer clock.mutex.Unlock()
		return clock.ticks != nil
	})
	clock.ticks <- clock.Now()
	if err := <-done; !errors.Is(err, errEmit) || failures.count() != 1 || calls != 2 || !clock.stopped {
		t.Fatalf("error = %v, failures = %d, calls = %d", err, failures.count(), calls)
	}
	if !strings.Contains(logs.String(), `msg="source poll failed" source=feed error="broker refused"`) {
		t.Fatalf("logs = %q", logs.String())
	}
	if message := (&PollError{Source: "feed", Cause: errEmit}).Error(); message != "feed poll failed: broker refused" {
		t.Fatalf("message = %q", message)
	}
}

func TestPoller_PollEvery_StopsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	poller := poller{source: "feed", clock: newFakeClock(), interval: time.Minute, failures: &recordingFailures{}}
	if err := poller.PollEvery(ctx, func(context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
}

func parseWithFormat(t *testing.T, format, reference, body string) ([]ingestion.SourceItem, error) {
	t.Helper()
	dependencies, _, _ := newDependencies(newFakeClock())
	for _, candidate := range buildDocumentFormats(DocumentSettings{}, dependencies) {
		if candidate.name == format {
			return candidate.parseItems([]byte(body), reference)
		}
	}
	t.Fatalf("format %s not built", format)
	return nil, nil
}

func TestDocumentFormats_ParseItems_WrongShape(t *testing.T) {
	cases := []struct {
		format string
		body   string
		err    error
	}{
		{format: target.FormatGreenhouse, body: `{"postings":[]}`, err: errUnexpectedDocumentShape},
		{format: target.FormatAshby, body: `{"data":[]}`, err: errUnexpectedDocumentShape},
		{format: target.FormatGupy, body: `{"jobs":[]}`, err: errUnexpectedDocumentShape},
		{format: target.FormatRemotive, body: `{"data":[]}`, err: errUnexpectedDocumentShape},
	}
	for _, testCase := range cases {
		t.Run(testCase.format, func(t *testing.T) {
			if _, err := parseWithFormat(t, testCase.format, "acme", testCase.body); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func TestDocumentFormats_ParseItems_InvalidJSON(t *testing.T) {
	for _, format := range []string{target.FormatGreenhouse, target.FormatLever, target.FormatAshby, target.FormatGupy, target.FormatRemotive} {
		if _, err := parseWithFormat(t, format, "acme", `{"jobs":`); err == nil {
			t.Fatalf("%s accepted broken JSON", format)
		}
	}
	if _, err := parseWithFormat(t, target.FormatLever, "acme", `{"id":"x"}`); err == nil {
		t.Fatal("lever accepted an object")
	}
}

func TestDocumentFormat_BuildTargetURL_RejectsInvalidSlug(t *testing.T) {
	format := buildSlugFormat(target.FormatGreenhouse, map[string]string{target.FormatGreenhouse: "https://boards.example/v1/{slug}/jobs"}, parseGreenhouseItems)
	for _, reference := range []string{"a/b", "..", "a" + strings.Repeat("b", 63)} {
		if _, err := format.buildTargetURL(reference); !errors.Is(err, target.ErrInvalidTarget) {
			t.Fatalf("reference %q: error = %v, want %v", reference, err, target.ErrInvalidTarget)
		}
	}
	address, err := format.buildTargetURL("acme-labs")
	if err != nil || address != "https://boards.example/v1/acme-labs/jobs" {
		t.Fatalf("address = %q, error = %v", address, err)
	}
}

func TestDocumentFormat_ParseItems_KeepsEmptyIdentifierEmpty(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatLever, "beta", `[{"id":"","text":"Go"}]`)
	if err != nil || len(items) != 1 || items[0].ExternalID != "" {
		t.Fatalf("items = %+v, error = %v", items, err)
	}
}

type blockingBoard struct {
	mutex     sync.Mutex
	requested []string
	onRequest func()
}

func (b *blockingBoard) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	b.mutex.Lock()
	b.requested = append(b.requested, request.URL.Path)
	onRequest := b.onRequest
	b.onRequest = nil
	b.mutex.Unlock()
	if onRequest != nil {
		onRequest()
	}
	writer.Write([]byte(`{"jobs":[]}`))
}

func (b *blockingBoard) listRequested() []string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return append([]string{}, b.requested...)
}

func TestDocumentConnector_ReplaceTargets_DuringPoll(t *testing.T) {
	board := &blockingBoard{}
	server := httptest.NewServer(board)
	t.Cleanup(server.Close)
	dependencies, _, _ := newDependencies(newFakeClock())
	settings := DocumentSettings{
		PollInterval: time.Minute, Concurrency: 1,
		URLTemplates: map[string]string{target.FormatAshby: server.URL + "/{slug}"},
		Seeds:        map[string][]string{target.FormatAshby: {"old-one", "old-two"}},
	}
	format := buildSlugFormat(target.FormatAshby, settings.URLTemplates, parseAshbyItems)
	connector := NewDocumentConnector(format, settings, dependencies, &memorySeen{seen: map[string]bool{}}, newMemoryHistory())
	board.onRequest = func() { connector.ReplaceTargets([]string{"new-one"}) }
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); err != nil {
		t.Fatal(err)
	}
	if got := board.listRequested(); !reflect.DeepEqual(got, []string{"/old-one", "/old-two"}) {
		t.Fatalf("first tick requested %v", got)
	}
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); err != nil {
		t.Fatal(err)
	}
	if got := board.listRequested(); !reflect.DeepEqual(got, []string{"/old-one", "/old-two", "/new-one"}) {
		t.Fatalf("second tick requested %v", got)
	}
}

func TestDocumentConnector_ReplaceTargets_CopiesTheList(t *testing.T) {
	dependencies, _, _ := newDependencies(newFakeClock())
	connector := NewDocumentConnectors(DocumentSettings{Concurrency: 1}, dependencies, &memorySeen{}, newMemoryHistory())[2]
	references := []string{"acme"}
	connector.ReplaceTargets(references)
	references[0] = "changed"
	if got := *connector.targets.Load(); !reflect.DeepEqual(got, []string{"acme"}) || connector.Name() != target.FormatGreenhouse || connector.Source() != signal.SourceDocument {
		t.Fatalf("targets = %v, name = %s", got, connector.Name())
	}
}

func TestNewDocumentConnectors_OnePerFormat(t *testing.T) {
	dependencies, _, _ := newDependencies(newFakeClock())
	connectors := NewDocumentConnectors(DocumentSettings{Concurrency: 1}, dependencies, &memorySeen{}, newMemoryHistory())
	names := []string{}
	for _, connector := range connectors {
		names = append(names, connector.Name())
	}
	want := []string{
		target.FormatRSS, target.FormatAtom, target.FormatGreenhouse, target.FormatLever, target.FormatAshby, target.FormatWorkable,
		target.FormatSmartRecruiters, target.FormatRecruitee, target.FormatTeamtailor, target.FormatPersonio, target.FormatGupy, target.FormatRemotive,
		target.FormatStructuredData,
	}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("names = %v, want %v", names, want)
	}
}

func TestPosting_BuildAttributes_TruncatesLongValues(t *testing.T) {
	attributes := posting{title: strings.Repeat("é", 600), organization: "  "}.buildAttributes()
	if len([]rune(attributes[signal.AttributeTitle])) != 512 || len(attributes) != 1 {
		t.Fatalf("attributes = %v", attributes)
	}
}

func TestDocumentSettings_SelectPollInterval_UsesFeedIntervalOnlyForFeeds(t *testing.T) {
	settings := DocumentSettings{PollInterval: time.Hour, FeedPollInterval: time.Minute}
	cases := []struct {
		format documentFormat
		want   time.Duration
	}{
		{format: documentFormat{name: target.FormatRSS, source: signal.SourceFeed}, want: time.Minute},
		{format: documentFormat{name: target.FormatAshby, source: signal.SourceDocument}, want: time.Hour},
	}
	for _, testCase := range cases {
		if got := settings.selectPollInterval(testCase.format); got != testCase.want {
			t.Fatalf("%s interval = %v, want %v", testCase.format.name, got, testCase.want)
		}
	}
}
