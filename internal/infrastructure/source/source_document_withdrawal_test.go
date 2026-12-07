package source

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	boardWithJob  = `{"jobs":[{"id":"a-1","title":"Go Engineer","jobUrl":"https://jobs.ashbyhq.com/gamma/a-1"}]}`
	boardWithout  = `{"jobs":[]}`
	withdrawnItem = "ashby:gamma:a-1"
)

type memoryHistory struct {
	mutex     sync.Mutex
	snapshots map[string][2][]string
	readError error
	saveError error
}

func newMemoryHistory() *memoryHistory {
	return &memoryHistory{snapshots: map[string][2][]string{}}
}

func (h *memoryHistory) ReadSnapshots(_ context.Context, targetKey string) ([]string, []string, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	pair := h.snapshots[targetKey]
	return pair[0], pair[1], h.readError
}

func (h *memoryHistory) WriteSnapshots(_ context.Context, targetKey string, older, newer []string) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.snapshots[targetKey] = [2][]string{older, newer}
	return h.saveError
}

type scriptedBoard struct {
	mutex  sync.Mutex
	bodies []string
	status int
}

func (b *scriptedBoard) ServeHTTP(writer http.ResponseWriter, _ *http.Request) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if b.status != 0 {
		writer.WriteHeader(b.status)
		return
	}
	body := b.bodies[0]
	if len(b.bodies) > 1 {
		b.bodies = b.bodies[1:]
	}
	writer.Write([]byte(body))
}

func (b *scriptedBoard) failNext(status int) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.status = status
}

func startBoard(t *testing.T, board *scriptedBoard) (*DocumentConnector, *memoryHistory) {
	t.Helper()
	server := httptest.NewServer(board)
	t.Cleanup(server.Close)
	dependencies, _, _ := newDependencies(newFakeClock())
	settings := DocumentSettings{
		PollInterval: time.Minute, Concurrency: 1,
		URLTemplates: map[string]string{target.FormatAshby: server.URL + "/{slug}"},
		Seeds:        map[string][]string{target.FormatAshby: {"gamma"}},
	}
	history := newMemoryHistory()
	format := buildSlugFormat(target.FormatAshby, settings.URLTemplates, parseAshbyItems)
	return NewDocumentConnector(format, settings, dependencies, &memorySeen{seen: map[string]bool{}}, history), history
}

func collectWithdrawals(items []ingestion.SourceItem) []string {
	withdrawn := []string{}
	for _, item := range items {
		if item.IsWithdrawal {
			withdrawn = append(withdrawn, item.ExternalID)
		}
	}
	return withdrawn
}

func TestDocumentConnector_Poll_WithdrawsAfterTwoAbsences(t *testing.T) {
	board := &scriptedBoard{bodies: []string{boardWithJob, boardWithout, boardWithout, boardWithout}}
	connector, _ := startBoard(t, board)
	for poll, want := range [][]string{{}, {}, {withdrawnItem}, {}} {
		var items []ingestion.SourceItem
		if err := connector.poll(context.Background(), collectEmit(&items)); err != nil {
			t.Fatal(err)
		}
		if got := collectWithdrawals(items); !slices.Equal(got, want) {
			t.Fatalf("poll %d withdrew %v, want %v", poll+1, got, want)
		}
	}
}

func TestDocumentConnector_Poll_FailedPollKeepsItems(t *testing.T) {
	board := &scriptedBoard{bodies: []string{boardWithJob, boardWithout}}
	connector, history := startBoard(t, board)
	var items []ingestion.SourceItem
	if err := connector.poll(context.Background(), collectEmit(&items)); err != nil {
		t.Fatal(err)
	}
	board.failNext(http.StatusBadGateway)
	var failed *PollError
	for range 3 {
		if err := connector.poll(context.Background(), collectEmit(&items)); !errors.As(err, &failed) {
			t.Fatalf("error = %v", err)
		}
	}
	if withdrawn := collectWithdrawals(items); len(withdrawn) != 0 {
		t.Fatalf("withdrawn = %v", withdrawn)
	}
	if pair := history.snapshots["ashby:gamma"]; !slices.Equal(pair[1], []string{withdrawnItem}) {
		t.Fatalf("history = %v", pair)
	}
}

func TestDocumentConnector_Poll_HistoryErrors(t *testing.T) {
	var failed *PollError
	board := &scriptedBoard{bodies: []string{boardWithout}}
	connector, history := startBoard(t, board)
	history.readError = errEmit
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("read error = %v", err)
	}
	history.readError, history.saveError = nil, errEmit
	if err := connector.poll(context.Background(), collectEmit(new([]ingestion.SourceItem))); !errors.As(err, &failed) {
		t.Fatalf("save error = %v", err)
	}
	history.saveError = nil
	history.snapshots["ashby:gamma"] = [2][]string{{withdrawnItem}, nil}
	emitFails := func(context.Context, []ingestion.SourceItem) error { return errEmit }
	if err := connector.poll(context.Background(), emitFails); !errors.Is(err, errEmit) {
		t.Fatalf("emit error = %v", err)
	}
}
