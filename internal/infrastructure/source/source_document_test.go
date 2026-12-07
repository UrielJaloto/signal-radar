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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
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

func startFeeds(t *testing.T, servers ...*feedServer) (*FeedConnector, *memorySeen, *fakeClock) {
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
	return NewFeedConnector(FeedSettings{URLs: urls, PollInterval: time.Minute}, dependencies, seen), seen, clock
}

func TestFeedConnector_Poll_RSSAndAtom(t *testing.T) {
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
	if items[0] != first {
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

func TestFeedConnector_Poll_SkipsSeen(t *testing.T) {
	server := &feedServer{body: rssFeed, status: http.StatusOK}
	connector, seen, _ := startFeeds(t, server)
	_ = connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem)))
	connector.validators = map[string]feedValidators{}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || len(items) != 0 {
		t.Fatalf("second poll items = %d, error = %v", len(items), err)
	}
	seen.seen = map[string]bool{}
	connector.validators = map[string]feedValidators{}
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
	connector.validators = map[string]feedValidators{}
	items = nil
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil || len(items) != 1 || items[0].ExternalID != "https://go.dev/blog/no-guid" {
		t.Fatalf("retry items = %+v, error = %v", items, err)
	}
}

func TestFeedConnector_Poll_ConditionalHeaders(t *testing.T) {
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

func TestFeedConnector_Poll_RedirectToHTTP(t *testing.T) {
	plain := httptest.NewServer(&feedServer{body: rssFeed, status: http.StatusOK})
	t.Cleanup(plain.Close)
	connector, _, _ := startFeeds(t, &feedServer{location: plain.URL, status: http.StatusFound})
	var items []ingestion.SourceItem
	var failed *PollError
	if err := connector.poll(context.Background(), collectEmit(&items)); !errors.As(err, &failed) || !errors.Is(err, httpclient.ErrRedirectRefused) || len(items) != 0 {
		t.Fatalf("error = %v, items = %d", err, len(items))
	}
}

func TestFeedConnector_Poll_BodyLimit(t *testing.T) {
	connector, _, _ := startFeeds(t, &feedServer{body: "<rss>" + strings.Repeat("x", 6<<20) + "</rss>", status: http.StatusOK})
	var items []ingestion.SourceItem
	var failed *PollError
	if err := connector.poll(context.Background(), collectEmit(&items)); !errors.As(err, &failed) || !errors.Is(err, httpclient.ErrBodyTooLarge) || len(items) != 0 {
		t.Fatalf("error = %v, items = %d", err, len(items))
	}
}

func TestFeedConnector_Poll_SkipsAfterFiveFailures(t *testing.T) {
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

func TestFeedConnector_Poll_InvalidDocuments(t *testing.T) {
	var failed *PollError
	for _, body := range []string{"<rss><channel>", `<html><body>not a feed</body></html>`} {
		connector, _, _ := startFeeds(t, &feedServer{body: body, status: http.StatusOK})
		if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
			t.Fatalf("body %q: error = %v", body, err)
		}
	}
}

func TestFeedConnector_Poll_SeenStoreErrors(t *testing.T) {
	connector, seen, _ := startFeeds(t, &feedServer{body: rssFeed, status: http.StatusOK})
	var failed *PollError
	seen.listError = errEmit
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("list error = %v", err)
	}
	seen.listError, seen.saveError = nil, errEmit
	connector.validators = map[string]feedValidators{}
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("save error = %v", err)
	}
}

func TestFeedConnector_Stream_StopsOnEmitError(t *testing.T) {
	connector, _, _ := startFeeds(t, &feedServer{body: rssFeed, status: http.StatusOK})
	connector.settings.URLs = append(connector.settings.URLs, "://bad")
	connector.breakers["://bad"] = resilience.NewBreaker(feedBreakerSettings, connector.clock)
	err := connector.Stream(context.Background(), "ignored", func(context.Context, []ingestion.SourceItem) error { return errEmit })
	if !errors.Is(err, errEmit) || connector.Name() != "feed" {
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
