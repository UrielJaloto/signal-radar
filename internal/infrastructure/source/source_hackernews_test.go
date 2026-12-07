package source

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type hackerNewsServer struct {
	mutex       sync.Mutex
	maximumItem int64
	items       map[int64]string
	fetched     []int64
}

func (s *hackerNewsServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if request.URL.Path == "/maxitem.json" {
		fmt.Fprint(writer, s.maximumItem)
		return
	}
	id, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(request.URL.Path, "/item/"), ".json"), 10, 64)
	s.fetched = append(s.fetched, id)
	body, isKnown := s.items[id]
	if !isKnown {
		body = fmt.Sprintf(`{"id":%d,"type":"comment","by":"pg","time":1700000000,"text":"<p>item</p>"}`, id)
	}
	fmt.Fprint(writer, body)
}

func (s *hackerNewsServer) setItem(id int64, body string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.items[id] = body
}

type recordingFailures struct {
	mutex   sync.Mutex
	sources []string
}

func (f *recordingFailures) RecordPollFailure(source string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.sources = append(f.sources, source)
}

func (f *recordingFailures) count() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return len(f.sources)
}

func newDependencies(clock *fakeClock) (PollingDependencies, *recordingDrops, *recordingFailures) {
	drops, failures := &recordingDrops{}, &recordingFailures{}
	client := httpclient.NewClient(httpclient.ClientSettings{TotalTimeout: 5 * time.Second})
	return PollingDependencies{Client: client, Clock: clock, Drops: drops, Failures: failures, Logger: slog.New(slog.DiscardHandler)}, drops, failures
}

func startHackerNews(t *testing.T, maximumItem int64, items map[int64]string) (*hackerNewsServer, *HackerNewsConnector, *recordingDrops) {
	t.Helper()
	server := &hackerNewsServer{maximumItem: maximumItem, items: items}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	dependencies, drops, _ := newDependencies(newFakeClock())
	return server, NewHackerNewsConnector(HackerNewsSettings{BaseURL: httpServer.URL, PollInterval: time.Minute}, dependencies), drops
}

func collectEmit(items *[]ingestion.SourceItem) func(context.Context, []ingestion.SourceItem) error {
	return func(_ context.Context, batch []ingestion.SourceItem) error {
		*items = append(*items, batch...)
		return nil
	}
}

func TestHackerNewsConnector_Poll_Cases(t *testing.T) {
	_, connector, _ := startHackerNews(t, 103, map[int64]string{
		101: `{"id":101,"type":"story","by":"pg","time":1700000000,"title":"Show HN: radar","text":"<p>Go &amp; Kafka</p>"}`,
		102: `{"id":102,"type":"story","dead":true}`,
		103: `{"id":103,"type":"comment","by":"dang","time":1700000060,"text":"nice"}`,
	})
	var items []ingestion.SourceItem
	run := &hackerNewsRun{position: 100, nullTicks: map[int64]int{}, emit: collectEmit(&items)}
	if err := connector.poll(context.Background(), run); err != nil {
		t.Fatalf("error = %v", err)
	}
	if len(items) != 2 || items[0].ExternalID != "101" || items[1].ExternalID != "103" || run.position != 103 {
		t.Fatalf("items = %+v, position = %d", items, run.position)
	}
	want := ingestion.SourceItem{
		ExternalID: "101", URL: "https://news.ycombinator.com/item?id=101", AuthorHandle: "pg", Text: "Show HN: radar\n\nGo & Kafka",
		PublishedAt: time.Unix(1700000000, 0).UTC(), Cursor: "101",
	}
	if !reflect.DeepEqual(items[0], want) {
		t.Fatalf("item = %+v, want %+v", items[0], want)
	}
}

func TestHackerNewsConnector_Poll_At500PerTick(t *testing.T) {
	server, connector, _ := startHackerNews(t, 2100, map[int64]string{})
	var items []ingestion.SourceItem
	run := &hackerNewsRun{position: 100, nullTicks: map[int64]int{}, emit: collectEmit(&items)}
	if err := connector.poll(context.Background(), run); err != nil {
		t.Fatalf("error = %v", err)
	}
	if len(server.fetched) != 500 || run.position != 600 {
		t.Fatalf("fetched = %d, position = %d", len(server.fetched), run.position)
	}
}

func TestHackerNewsConnector_FirstRun(t *testing.T) {
	server, connector, _ := startHackerNews(t, 1000, map[int64]string{})
	ctx, cancel := context.WithCancel(context.Background())
	emitted := 0
	err := connector.Stream(ctx, "", func(context.Context, []ingestion.SourceItem) error {
		emitted++
		if emitted == 100 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || server.fetched[0] < 901 || connector.Name() != "hackernews" {
		t.Fatalf("error = %v, first fetched = %d", err, server.fetched[0])
	}
}

func TestHackerNewsConnector_Poll_NullItem(t *testing.T) {
	server, connector, drops := startHackerNews(t, 102, map[int64]string{101: "null"})
	var items []ingestion.SourceItem
	run := &hackerNewsRun{position: 100, nullTicks: map[int64]int{}, emit: collectEmit(&items)}
	if err := connector.poll(context.Background(), run); err != nil || len(items) != 0 || run.position != 100 {
		t.Fatalf("first tick: items = %d, position = %d, error = %v", len(items), run.position, err)
	}
	server.setItem(101, `{"id":101,"type":"story","title":"late"}`)
	if err := connector.poll(context.Background(), run); err != nil || len(items) != 2 || run.position != 102 {
		t.Fatalf("second tick: items = %d, position = %d, error = %v", len(items), run.position, err)
	}
	server.maximumItem = 103
	server.setItem(103, "null")
	for range nullTicksBeforeSkip {
		_ = connector.poll(context.Background(), run)
	}
	if run.position != 103 || len(drops.reasons) != 1 || drops.reasons[0] != "hackernews:unavailable" {
		t.Fatalf("position = %d, drops = %v", run.position, drops.reasons)
	}
}

func TestHackerNewsConnector_Poll_Errors(t *testing.T) {
	server, connector, _ := startHackerNews(t, 101, map[int64]string{101: "{"})
	run := &hackerNewsRun{position: 100, nullTicks: map[int64]int{}, emit: collectEmit(new([]ingestion.SourceItem))}
	var failed *PollError
	if err := connector.poll(context.Background(), run); !errors.As(err, &failed) || run.position != 100 {
		t.Fatalf("error = %v, position = %d", err, run.position)
	}
	server.setItem(101, `{"id":101,"type":"story","title":"x"}`)
	failing := &hackerNewsRun{position: 100, nullTicks: map[int64]int{}, emit: func(context.Context, []ingestion.SourceItem) error { return errEmit }}
	if err := connector.poll(context.Background(), failing); !errors.Is(err, errEmit) {
		t.Fatalf("emit error = %v", err)
	}
	connector.settings.BaseURL = "http://127.0.0.1:1"
	if err := connector.poll(context.Background(), run); !errors.As(err, &failed) {
		t.Fatalf("offline error = %v", err)
	}
	connector.settings.BaseURL = "://bad"
	if err := connector.poll(context.Background(), run); !errors.As(err, &failed) {
		t.Fatalf("bad url error = %v", err)
	}
}
