package ingestion

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const cursorInterval = 1000

var (
	now      = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	errStore = errors.New("store failed")
)

type fakeConnector struct {
	items        []SourceItem
	startCursor  string
	emitErrors   []error
	cancelAfter  int
	cancel       context.CancelFunc
	streamCalled bool
	name         string
}

func (f *fakeConnector) Name() string {
	if f.name == "" {
		return signal.SourceBluesky
	}
	return f.name
}

func (f *fakeConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, SourceItem) error) error {
	f.streamCalled, f.startCursor = true, startCursor
	for index, item := range f.items {
		if f.cancel != nil && index == f.cancelAfter {
			f.cancel()
			return ctx.Err()
		}
		err := emit(ctx, item)
		var dropped *DroppedItemError
		if errors.As(err, &dropped) {
			f.emitErrors = append(f.emitErrors, err)
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

type ingestionFakes struct {
	published       []RawSignal
	failOnPublish   int
	cursors         map[string]string
	cursorWrites    []string
	readError       error
	isWriteCanceled bool
	writeError      error
	awaitError      error
	events          []string
}

func newIngestionFakes() *ingestionFakes {
	return &ingestionFakes{cursors: map[string]string{}}
}

func (i *ingestionFakes) PublishRaw(_ context.Context, raw RawSignal) error {
	if i.failOnPublish == len(i.published)+1 {
		return errStore
	}
	i.published = append(i.published, raw)
	return nil
}

func (i *ingestionFakes) AwaitPublished(_ context.Context, source string) error {
	i.events = append(i.events, "await "+source)
	return i.awaitError
}

func (i *ingestionFakes) ReadCursor(_ context.Context, source string) (string, error) {
	return i.cursors[source], i.readError
}

func (i *ingestionFakes) WriteCursor(ctx context.Context, source, cursor string) error {
	if i.writeError != nil {
		return i.writeError
	}
	if ctx.Err() != nil {
		i.isWriteCanceled = true
	}
	i.cursors[source] = cursor
	i.events = append(i.events, "write "+cursor)
	i.cursorWrites = append(i.cursorWrites, cursor)
	return nil
}

func (i *ingestionFakes) Now() time.Time { return now }

func validItems(count int) []SourceItem {
	items := make([]SourceItem, 0, count)
	for index := range count {
		number := strconv.Itoa(index + 1)
		items = append(items, SourceItem{
			ExternalID: "id" + number, URL: "https://bsky.app/post/" + number, Text: "golang " + number,
			PublishedAt: now.Add(-time.Minute), Cursor: "c" + number,
		})
	}
	return items
}

func TestService_RunConnector_PublishesNormalized(t *testing.T) {
	fakes := newIngestionFakes()
	connector := &fakeConnector{items: validItems(3)}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fakes.published) != 3 {
		t.Fatalf("published = %d", len(fakes.published))
	}
	for index, raw := range fakes.published {
		want := signal.CalculateFingerprint(signal.SourceBluesky, "id"+strconv.Itoa(index+1))
		if raw.Fingerprint != want || !raw.ReceivedAt.Equal(now) || raw.Source != signal.SourceBluesky {
			t.Fatalf("raw = %+v", raw)
		}
	}
	if !slices.Equal(fakes.cursorWrites, []string{"c3"}) {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
}

func TestService_RunConnector_DropsInvalid(t *testing.T) {
	fakes := newIngestionFakes()
	base := validItems(1)[0]
	emptyText, badURL, emptyID, zeroTime := base, base, base, base
	emptyText.Text, badURL.URL, emptyID.ExternalID, zeroTime.PublishedAt = " ", "ftp://x", "", time.Time{}
	connector := &fakeConnector{items: []SourceItem{emptyText, badURL, emptyID, zeroTime}}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"empty", "invalid_url", "invalid_external_id", "missing_published_at"}
	if len(connector.emitErrors) != len(want) || len(fakes.published) != 0 || len(fakes.cursorWrites) != 0 {
		t.Fatalf("errors = %v, published = %d", connector.emitErrors, len(fakes.published))
	}
	for index, err := range connector.emitErrors {
		var dropped *DroppedItemError
		if !errors.As(err, &dropped) || dropped.Reason != want[index] || err.Error() != "dropped source item: "+want[index] {
			t.Fatalf("error %d = %v, want reason %s", index, err, want[index])
		}
	}
}

func TestService_RunConnector_CursorEvery1000(t *testing.T) {
	fakes := newIngestionFakes()
	if err := NewService(&fakeConnector{items: validItems(2500)}, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(fakes.cursorWrites, []string{"c1000", "c2000", "c2500"}) {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
}

func TestService_RunConnector_PublishFailure(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.failOnPublish = 3
	err := NewService(&fakeConnector{items: validItems(5)}, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background())
	if !errors.Is(err, errStore) || fakes.cursors[signal.SourceBluesky] != "c2" {
		t.Fatalf("error = %v, cursor = %s", err, fakes.cursors[signal.SourceBluesky])
	}
}

func TestService_RunConnector_StartCursor(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.cursors[signal.SourceBluesky] = "c9"
	connector := &fakeConnector{}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background()); err != nil || connector.startCursor != "c9" || len(fakes.cursorWrites) != 0 {
		t.Fatalf("start = %s, writes = %v, error = %v", connector.startCursor, fakes.cursorWrites, err)
	}
}

func TestService_RunConnector_CursorReadFailure(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.readError = errStore
	connector := &fakeConnector{items: validItems(1)}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background()); !errors.Is(err, errStore) || connector.streamCalled {
		t.Fatalf("error = %v, stream called = %v", err, connector.streamCalled)
	}
}

func TestService_RunConnector_Canceled(t *testing.T) {
	fakes := newIngestionFakes()
	ctx, cancel := context.WithCancel(context.Background())
	connector := &fakeConnector{items: validItems(5), cancelAfter: 2, cancel: cancel}
	err := NewService(connector, fakes, fakes, fakes, cursorInterval).RunConnector(ctx)
	if !errors.Is(err, context.Canceled) || !slices.Equal(fakes.cursorWrites, []string{"c2"}) || fakes.isWriteCanceled {
		t.Fatalf("error = %v, writes = %v, canceled write = %v", err, fakes.cursorWrites, fakes.isWriteCanceled)
	}
}

func TestService_RunConnector_AlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fakes := newIngestionFakes()
	connector := &fakeConnector{}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).RunConnector(ctx); !errors.Is(err, context.Canceled) || connector.streamCalled {
		t.Fatalf("error = %v", err)
	}
}

func TestService_RunConnector_UnknownSource(t *testing.T) {
	fakes := newIngestionFakes()
	err := NewService(&fakeConnector{name: "myspace", items: validItems(1)}, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background())
	if !errors.Is(err, signal.ErrInvalidSource) || len(fakes.published) != 0 {
		t.Fatalf("error = %v, published = %d", err, len(fakes.published))
	}
}

func TestService_RunConnector_CursorWriteFailure(t *testing.T) {
	cases := []struct {
		name  string
		items int
	}{
		{name: "periodic write", items: 1000},
		{name: "final write", items: 1},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newIngestionFakes()
			fakes.writeError = errStore
			if err := NewService(&fakeConnector{items: validItems(testCase.items)}, fakes, fakes, fakes, cursorInterval).RunConnector(context.Background()); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_RunConnector_AwaitsEveryPublishBeforeWritingTheCursor(t *testing.T) {
	fakes := newIngestionFakes()
	if err := NewService(&fakeConnector{items: validItems(5)}, fakes, fakes, fakes, 2).RunConnector(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"await bluesky", "write c2", "await bluesky", "write c4", "await bluesky", "write c5"}
	if !slices.Equal(fakes.events, want) {
		t.Fatalf("events = %v, want %v", fakes.events, want)
	}
}

func TestService_RunConnector_WithAFailedPublish_KeepsTheCursor(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.awaitError = errStore
	err := NewService(&fakeConnector{items: validItems(3)}, fakes, fakes, fakes, 2).RunConnector(context.Background())
	if !errors.Is(err, errStore) || len(fakes.cursorWrites) != 0 {
		t.Fatalf("error = %v, cursor writes = %v", err, fakes.cursorWrites)
	}
}
