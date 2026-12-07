package source

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const mastodonTimeline = `[
{"id":"110","created_at":"2026-03-02T10:00:00Z","url":"https://example.social/@acme/110","content":"<p>Acme hires a <b>Go</b> engineer</p>","account":{"acct":"acme"}},
{"id":"105","created_at":"2026-03-01T10:00:00Z","url":"https://example.social/@beta/105","content":"<p>Beta needs Go help</p>","account":{"acct":"beta@other.social"}}
]`

type resolverTo struct {
	address netip.Addr
}

func (r resolverTo) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{r.address}, nil
}

type mastodonServer struct {
	body     string
	requests atomic.Int32
	query    atomic.Value
}

func (s *mastodonServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.requests.Add(1)
	s.query.Store(request.URL.RawQuery)
	if request.URL.Path != "/api/v1/timelines/tag/golang" {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	fmt.Fprint(writer, s.body)
}

func startMastodon(t *testing.T, server *mastodonServer, resolved netip.Addr) (*MastodonConnector, MastodonTag) {
	t.Helper()
	httpServer := httptest.NewTLSServer(server)
	t.Cleanup(httpServer.Close)
	address, err := url.Parse(httpServer.URL)
	if err != nil {
		t.Fatal(err)
	}
	guard := httpclient.NewGuard([]netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")})
	dialer := httpclient.NewGuardedDialer(guard, resolverTo{address: resolved})
	transport := &http.Transport{DialContext: dialer.DialContext, TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	dependencies, _, _ := newDependencies(newFakeClock())
	dependencies.Client = &http.Client{Transport: transport, Timeout: 5 * time.Second}
	tag := MastodonTag{Instance: "example.social:" + address.Port(), Tag: "golang"}
	return NewMastodonConnector(MastodonSettings{PollInterval: time.Minute, Tags: []MastodonTag{tag}}, dependencies), tag
}

func TestMastodonConnector_Poll_EmitsOldestFirst(t *testing.T) {
	server := &mastodonServer{body: mastodonTimeline}
	connector, tag := startMastodon(t, server, netip.MustParseAddr("127.0.0.1"))
	cursors := mastodonCursors{}
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), cursors, collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(collectIDs(items), []string{tag.Instance + "/105", tag.Instance + "/110"}) {
		t.Fatalf("items = %v", collectIDs(items))
	}
	newest := items[1]
	if newest.Text != "Acme hires a Go engineer" || newest.AuthorHandle != "acme" || cursors[tag.key()] != 110 {
		t.Fatalf("newest = %+v, cursors = %v", newest, cursors)
	}
	if newest.Cursor != fmt.Sprintf(`{%q:110}`, tag.key()) || connector.Name() != "mastodon" || connector.Source() != signal.SourceMastodon {
		t.Fatalf("cursor = %s", newest.Cursor)
	}
	items = nil
	if err := connector.poll(context.Background(), cursors, collectEmit(&items)); err != nil || len(items) != 0 {
		t.Fatalf("second poll = %v, error = %v", collectIDs(items), err)
	}
	if query, _ := server.query.Load().(string); query != "limit=40&since_id=110" {
		t.Fatalf("query = %s", query)
	}
}

func TestMastodonConnector_Poll_PrivateAddress(t *testing.T) {
	server := &mastodonServer{body: mastodonTimeline}
	connector, _ := startMastodon(t, server, netip.MustParseAddr("10.0.0.1"))
	err := connector.poll(context.Background(), mastodonCursors{}, collectEmit(new([]ingestion.SourceItem)))
	var failed *PollError
	if !errors.As(err, &failed) || !errors.Is(err, httpclient.ErrBlockedDestination) || server.requests.Load() != 0 {
		t.Fatalf("error = %v, requests = %d", err, server.requests.Load())
	}
}

func TestMastodonConnector_Poll_Errors(t *testing.T) {
	var failed *PollError
	broken := &mastodonServer{body: "{"}
	connector, _ := startMastodon(t, broken, netip.MustParseAddr("127.0.0.1"))
	if err := connector.poll(context.Background(), mastodonCursors{}, collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("decode error = %v", err)
	}
	working := &mastodonServer{body: mastodonTimeline}
	connector, _ = startMastodon(t, working, netip.MustParseAddr("127.0.0.1"))
	emitFails := func(context.Context, []ingestion.SourceItem) error { return errEmit }
	if err := connector.poll(context.Background(), mastodonCursors{}, emitFails); !errors.Is(err, errEmit) {
		t.Fatalf("emit error = %v", err)
	}
	connector.tags = []MastodonTag{{Instance: "bad host", Tag: "golang"}}
	if err := connector.poll(context.Background(), mastodonCursors{}, emitFails); !errors.As(err, &failed) {
		t.Fatalf("request error = %v", err)
	}
}

func TestMastodonConnector_Stream_ResumesFromCursor(t *testing.T) {
	server := &mastodonServer{body: mastodonTimeline}
	connector, tag := startMastodon(t, server, netip.MustParseAddr("127.0.0.1"))
	var items []ingestion.SourceItem
	stop := func(_ context.Context, batch []ingestion.SourceItem) error {
		items = append(items, batch...)
		return errEmit
	}
	if err := connector.Stream(context.Background(), fmt.Sprintf(`{%q:105}`, tag.key()), stop); !errors.Is(err, errEmit) {
		t.Fatalf("error = %v", err)
	}
	if !slices.Equal(collectIDs(items), []string{tag.Instance + "/110"}) || len(parseMastodonCursors("not json")) != 0 {
		t.Fatalf("items = %v", collectIDs(items))
	}
}
