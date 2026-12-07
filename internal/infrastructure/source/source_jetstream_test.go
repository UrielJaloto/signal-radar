package source

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	createEvent = `{"did":"did:plc:abc","time_us":1725911162329308,"kind":"commit","commit":{"operation":"create",` +
		`"collection":"app.bsky.feed.post","rkey":"3l3qo2v","record":{"text":"Go 1.27 is out","langs":["en","pt"],"createdAt":"2024-09-09T19:46:02.102Z"}}}`
	deleteEvent   = `{"did":"did:plc:abc","time_us":1725911162329400,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post","rkey":"3l3qo2v"}}`
	identityEvent = `{"did":"did:plc:abc","time_us":1725911162329500,"kind":"identity"}`
	fallbackEvent = `{"did":"did:plc:xyz","time_us":1725911162000000,"kind":"commit","commit":{"operation":"create",` +
		`"collection":"app.bsky.feed.post","rkey":"9z","record":{"text":"sem idioma","createdAt":"yesterday"}}}`
)

var (
	errEmit    = errors.New("broker refused")
	idleWindow = 30 * time.Second
	identity   = resilience.BackoffSettings{BaseDelay: time.Second, MaximumDelay: time.Minute}
)

type timedWaiter struct {
	deadline time.Time
	channel  chan time.Time
}

type fakeClock struct {
	mutex   sync.Mutex
	now     time.Time
	waiters []timedWaiter
	ticks   chan time.Time
	stopped bool
}

func (c *fakeClock) NewTicker(time.Duration) (<-chan time.Time, func()) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.ticks = make(chan time.Time)
	return c.ticks, func() {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		c.stopped = true
	}
}

func (c *fakeClock) countWaiters() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.waiters)
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) After(duration time.Duration) <-chan time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	channel := make(chan time.Time, 1)
	c.waiters = append(c.waiters, timedWaiter{deadline: c.now.Add(duration), channel: channel})
	return channel
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(duration)
	pending := c.waiters[:0]
	for _, waiter := range c.waiters {
		if waiter.deadline.After(c.now) {
			pending = append(pending, waiter)
			continue
		}
		waiter.channel <- c.now
	}
	c.waiters = pending
}

type recordingDrops struct {
	mutex   sync.Mutex
	reasons []string
}

func (d *recordingDrops) CountDropped(source, reason string) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.reasons = append(d.reasons, source+":"+reason)
}

type jetstreamServer struct {
	mutex    sync.Mutex
	queries  []string
	messages []string
	isSilent bool
}

func (s *jetstreamServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	s.queries = append(s.queries, request.URL.RawQuery)
	messages, isSilent := s.messages, s.isSilent
	s.mutex.Unlock()
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	defer connection.CloseNow()
	for _, message := range messages {
		if err := connection.Write(request.Context(), websocket.MessageText, []byte(message)); err != nil {
			return
		}
	}
	if isSilent {
		<-request.Context().Done()
		return
	}
	_, _, _ = connection.Read(request.Context())
}

func (s *jetstreamServer) readQueries() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return append([]string(nil), s.queries...)
}

func startServer(t *testing.T, server *jetstreamServer) string {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	return "ws" + strings.TrimPrefix(httpServer.URL, "http")
}

func newConnector(urls []string, clock *fakeClock, drops DropRecorder) *JetstreamConnector {
	return NewJetstreamConnector(JetstreamSettings{URLs: urls, IdleTimeout: idleWindow}, clock, identity, drops, slog.New(slog.DiscardHandler))
}

type streamResult struct {
	items []ingestion.SourceItem
	err   error
}

func collectItems(ctx context.Context, connector *JetstreamConnector, cursor string, count int) <-chan streamResult {
	results, _ := watchItems(ctx, connector, cursor, count)
	return results
}

func watchItems(ctx context.Context, connector *JetstreamConnector, cursor string, count int) (<-chan streamResult, *atomic.Int32) {
	results := make(chan streamResult, 1)
	emitted := &atomic.Int32{}
	go func() {
		var items []ingestion.SourceItem
		err := connector.Stream(ctx, cursor, func(_ context.Context, batch []ingestion.SourceItem) error {
			items = append(items, batch...)
			emitted.Add(int32(len(batch)))
			if len(items) >= count {
				return errEmit
			}
			return nil
		})
		results <- streamResult{items: items, err: err}
	}()
	return results, emitted
}

func advanceUntil(t *testing.T, clock *fakeClock, step time.Duration, isDone func() bool) {
	t.Helper()
	deadline, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for !isDone() {
		if deadline.Err() != nil {
			t.Fatal("condition not reached")
		}
		clock.Advance(step)
		runtime.Gosched()
	}
}

func TestJetstreamConnector_Stream_EmitsCreatePosts(t *testing.T) {
	server := &jetstreamServer{messages: []string{deleteEvent, identityEvent, "not json", createEvent}}
	connector := newConnector([]string{startServer(t, server)}, newFakeClock(), &recordingDrops{})
	result := <-collectItems(context.Background(), connector, "", 1)
	if !errors.Is(result.err, errEmit) || len(result.items) != 1 {
		t.Fatalf("items = %d, error = %v", len(result.items), result.err)
	}
	want := ingestion.SourceItem{
		ExternalID: "did:plc:abc/3l3qo2v", URL: "https://bsky.app/profile/did:plc:abc/post/3l3qo2v", AuthorHandle: "did:plc:abc",
		Language: "en", Text: "Go 1.27 is out", PublishedAt: time.Date(2024, 9, 9, 19, 46, 2, 102000000, time.UTC), Cursor: "1725911162329308",
	}
	if got := result.items[0]; !reflect.DeepEqual(got, want) {
		t.Fatalf("item = %+v, want %+v", got, want)
	}
	if connector.Name() != "bluesky" || server.readQueries()[0] != "wantedCollections=app.bsky.feed.post" {
		t.Fatalf("name %q query %q", connector.Name(), server.readQueries()[0])
	}
}

func TestJetstreamConnector_Stream_LanguageAndTimeFallback(t *testing.T) {
	server := &jetstreamServer{messages: []string{fallbackEvent}}
	result := <-collectItems(context.Background(), newConnector([]string{startServer(t, server)}, newFakeClock(), &recordingDrops{}), "", 1)
	item := result.items[0]
	if item.Language != "" || !item.PublishedAt.Equal(time.UnixMicro(1725911162000000)) {
		t.Fatalf("item = %+v", item)
	}
}

func TestJetstreamConnector_Stream_RewindsCursor(t *testing.T) {
	server := &jetstreamServer{messages: []string{createEvent}}
	<-collectItems(context.Background(), newConnector([]string{startServer(t, server)}, newFakeClock(), &recordingDrops{}), "1700000000000000", 1)
	if query := server.readQueries()[0]; query != "wantedCollections=app.bsky.feed.post&cursor=1699999995000000" {
		t.Fatalf("query = %q", query)
	}
}

func TestJetstreamConnector_Stream_SwitchesURLAfterThreeFailures(t *testing.T) {
	refused := httptest.NewServer(http.NotFoundHandler())
	refusedURL := "ws" + strings.TrimPrefix(refused.URL, "http")
	refused.Close()
	server := &jetstreamServer{messages: []string{createEvent}}
	clock := newFakeClock()
	var dialed []string
	var mutex sync.Mutex
	connector := newConnector([]string{refusedURL, startServer(t, server)}, clock, &recordingDrops{})
	connector.dialer = func(ctx context.Context, url string) (websocketConnection, error) {
		mutex.Lock()
		dialed = append(dialed, url)
		mutex.Unlock()
		return openWebsocket(ctx, url)
	}
	results := collectItems(context.Background(), connector, "", 1)
	advanceUntil(t, clock, time.Second, func() bool { return len(server.readQueries()) > 0 })
	result := <-results
	mutex.Lock()
	defer mutex.Unlock()
	if len(dialed) != 4 || !strings.HasPrefix(dialed[2], refusedURL) || strings.HasPrefix(dialed[3], refusedURL) || len(result.items) != 1 {
		t.Fatalf("dialed = %v, items = %d", dialed, len(result.items))
	}
}

func TestJetstreamConnector_Stream_ReconnectsOnSilence(t *testing.T) {
	server := &jetstreamServer{messages: []string{createEvent}, isSilent: true}
	clock := newFakeClock()
	connector := newConnector([]string{startServer(t, server)}, clock, &recordingDrops{})
	logs := &lockedBuffer{}
	connector.logger = slog.New(slog.NewTextHandler(logs, nil))
	results, emitted := watchItems(context.Background(), connector, "", 2)
	advanceUntil(t, clock, 0, func() bool { return emitted.Load() == 1 })
	advanceUntil(t, clock, time.Second, func() bool { return len(server.readQueries()) >= 2 })
	if query := server.readQueries()[1]; query != "wantedCollections=app.bsky.feed.post&cursor=1725911157329308" {
		t.Fatalf("reconnect query = %q", query)
	}
	result := <-results
	if len(result.items) != 2 || !errors.Is(result.err, errEmit) {
		t.Fatalf("items = %d, error = %v", len(result.items), result.err)
	}
	if text := logs.String(); !strings.Contains(text, "jetstream connection lost") || !strings.Contains(text, "reading jetstream") {
		t.Fatalf("logs = %q", text)
	}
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

func TestJetstreamConnector_Stream_StopsWithContext(t *testing.T) {
	refused := httptest.NewServer(http.NotFoundHandler())
	refusedURL := "ws" + strings.TrimPrefix(refused.URL, "http")
	refused.Close()
	ctx, cancel := context.WithCancel(context.Background())
	clock := newFakeClock()
	results := collectItems(ctx, newConnector([]string{refusedURL}, clock, &recordingDrops{}), "", 1)
	advanceUntil(t, clock, 100*time.Millisecond, func() bool {
		clock.mutex.Lock()
		defer clock.mutex.Unlock()
		return len(clock.waiters) > 0
	})
	cancel()
	if result := <-results; !errors.Is(result.err, context.Canceled) {
		t.Fatalf("error = %v", result.err)
	}
	stopped := collectItems(ctx, newConnector([]string{refusedURL}, clock, &recordingDrops{}), "", 1)
	if result := <-stopped; !errors.Is(result.err, context.Canceled) {
		t.Fatalf("error = %v", result.err)
	}
}

func TestJetstreamConnector_Stream_EmitError(t *testing.T) {
	server := &jetstreamServer{messages: []string{createEvent}}
	result := <-collectItems(context.Background(), newConnector([]string{startServer(t, server)}, newFakeClock(), &recordingDrops{}), "", 1)
	if !errors.Is(result.err, errEmit) {
		t.Fatalf("error = %v", result.err)
	}
}

func TestReconnector_Wait_UsesBackoff(t *testing.T) {
	clock := newFakeClock()
	done := make(chan error, 1)
	go func() { done <- NewReconnector(identity, clock).Wait(context.Background(), 3) }()
	advanceUntil(t, clock, 0, func() bool {
		clock.mutex.Lock()
		defer clock.mutex.Unlock()
		return len(clock.waiters) == 1
	})
	clock.Advance(3999 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("returned before 4s")
	default:
	}
	clock.Advance(time.Millisecond)
	if err := <-done; err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestItemEmitter_EmitItem_Cases(t *testing.T) {
	drops := &recordingDrops{}
	emitter := itemEmitter{source: "bluesky", drops: drops}
	dropped := func(context.Context, []ingestion.SourceItem) error {
		return &ingestion.DroppedItemsError{Reasons: []string{"too_long", "empty"}}
	}
	if err := emitter.EmitItems(context.Background(), dropped, make([]ingestion.SourceItem, 3)); err != nil || !slices.Equal(drops.reasons, []string{"bluesky:too_long", "bluesky:empty"}) {
		t.Fatalf("error = %v, drops = %v", err, drops.reasons)
	}
	failing := func(context.Context, []ingestion.SourceItem) error { return errEmit }
	if err := emitter.EmitItem(context.Background(), failing, ingestion.SourceItem{}); !errors.Is(err, errEmit) {
		t.Fatalf("error = %v", err)
	}
	accepted := func(context.Context, []ingestion.SourceItem) error { return nil }
	if err := emitter.EmitItem(context.Background(), accepted, ingestion.SourceItem{}); err != nil {
		t.Fatalf("error = %v", err)
	}
}

func TestStripHTML_Cases(t *testing.T) {
	cases := map[string]string{
		`<p>Go &amp; <b>Rust</b></p><script>alert(1)</script><style>p{}</style>  done`: "Go & Rust done",
		"plain   text\n\twith  spaces": "plain text with spaces",
		"</script>closing first":       "closing first",
	}
	for input, want := range cases {
		if got := stripHTML(input); got != want {
			t.Fatalf("stripHTML(%q) = %q, want %q", input, got, want)
		}
	}
}

type wallClock struct{}

func (wallClock) Now() time.Time                                { return time.Now() }
func (wallClock) After(duration time.Duration) <-chan time.Time { return time.After(duration) }

func BenchmarkJetstreamConnector_Stream(b *testing.B) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		connection, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		defer connection.CloseNow()
		for range b.N {
			if connection.Write(request.Context(), websocket.MessageText, []byte(createEvent)) != nil {
				return
			}
		}
	}))
	defer server.Close()
	connector := NewJetstreamConnector(JetstreamSettings{URLs: []string{"ws" + strings.TrimPrefix(server.URL, "http")}, IdleTimeout: idleWindow},
		wallClock{}, identity, &recordingDrops{}, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	received := 0
	b.ResetTimer()
	_ = connector.Stream(ctx, "", func(_ context.Context, batch []ingestion.SourceItem) error {
		received += len(batch)
		if received >= b.N {
			cancel()
		}
		return nil
	})
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "signals/s")
}
