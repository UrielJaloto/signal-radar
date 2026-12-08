package ingestion

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"sync"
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
	batchSize    int
}

func (f *fakeConnector) Name() string {
	if f.name == "" {
		return signal.SourceBluesky
	}
	return f.name
}

func (f *fakeConnector) Source() string {
	return f.Name()
}

func (f *fakeConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, []SourceItem) error) error {
	f.streamCalled, f.startCursor = true, startCursor
	size := max(1, f.batchSize)
	for start := 0; start < len(f.items); start += size {
		if f.cancel != nil && start == f.cancelAfter {
			f.cancel()
			return ctx.Err()
		}
		err := emit(ctx, f.items[start:min(start+size, len(f.items))])
		var dropped *DroppedItemsError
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
	holdAcks        bool
	held            []chan error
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

func (i *ingestionFakes) Checkpoint(source string) <-chan error {
	i.events = append(i.events, "checkpoint "+source)
	acknowledged := make(chan error, 1)
	if i.holdAcks {
		i.held = append(i.held, acknowledged)
		return acknowledged
	}
	acknowledged <- i.awaitError
	return acknowledged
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

func TestService_Run_PublishesNormalized(t *testing.T) {
	fakes := newIngestionFakes()
	connector := &fakeConnector{items: validItems(3)}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fakes.published) != 3 {
		t.Fatalf("published = %d", len(fakes.published))
	}
	for index, raw := range fakes.published {
		want := signal.CalculateFingerprint(signal.SourceBluesky, "id"+strconv.Itoa(index+1))
		if raw.Fingerprint != want || !raw.Times.ReceivedAt.Equal(now) || raw.Source != signal.SourceBluesky {
			t.Fatalf("raw = %+v", raw)
		}
	}
	if !slices.Equal(fakes.cursorWrites, []string{"c3"}) {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
}

func TestService_Run_DropsInvalid(t *testing.T) {
	fakes := newIngestionFakes()
	base := validItems(1)[0]
	emptyText, badURL, emptyID, zeroTime := base, base, base, base
	emptyText.Text, badURL.URL, emptyID.ExternalID, zeroTime.PublishedAt = " ", "ftp://x", "", time.Time{}
	connector := &fakeConnector{items: []SourceItem{emptyText, badURL, emptyID, zeroTime}}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"empty", "invalid_url", "invalid_external_id", "missing_published_at"}
	if len(connector.emitErrors) != len(want) || len(fakes.published) != 0 || len(fakes.cursorWrites) != 0 {
		t.Fatalf("errors = %v, published = %d", connector.emitErrors, len(fakes.published))
	}
	for index, err := range connector.emitErrors {
		var dropped *DroppedItemsError
		if !errors.As(err, &dropped) || !slices.Equal(dropped.Reasons, want[index:index+1]) || err.Error() != "dropped source items: "+want[index] {
			t.Fatalf("error %d = %v, want reason %s", index, err, want[index])
		}
	}
}

func TestService_Run_DropsInvalidAttributesAndWithdrawals(t *testing.T) {
	fakes := newIngestionFakes()
	base := validItems(1)[0]
	badAttribute, timelessWithdrawal := base, SourceItem{ExternalID: "id9", IsWithdrawal: true}
	badAttribute.Attributes = map[string]string{"Bad": "x"}
	connector := &fakeConnector{items: []SourceItem{badAttribute, timelessWithdrawal}}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"invalid_attributes", "missing_published_at"}
	for index, err := range connector.emitErrors {
		var dropped *DroppedItemsError
		if !errors.As(err, &dropped) || !slices.Equal(dropped.Reasons, want[index:index+1]) {
			t.Fatalf("error %d = %v, want reason %s", index, err, want[index])
		}
	}
	if len(connector.emitErrors) != 2 || len(fakes.published) != 0 {
		t.Fatalf("errors = %v, published = %d", connector.emitErrors, len(fakes.published))
	}
}

func TestService_Run_PublishesAttributesAndWithdrawals(t *testing.T) {
	fakes := newIngestionFakes()
	item := validItems(1)[0]
	item.Attributes = map[string]string{signal.AttributeOrganization: "Acme"}
	withdrawal := SourceItem{ExternalID: "id1", PublishedAt: now.Add(-time.Hour), IsWithdrawal: true, Cursor: "c2"}
	connector := &fakeConnector{items: []SourceItem{item, withdrawal}}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fakes.published) != 2 {
		t.Fatalf("published = %+v", fakes.published)
	}
	published, withdrawn := fakes.published[0], fakes.published[1]
	if published.Kind != signal.KindPublished || published.Attributes[signal.AttributeOrganization] != "Acme" {
		t.Fatalf("published = %+v", published)
	}
	wantWithdrawn := RawSignal{
		Source: signal.SourceBluesky, ExternalID: "id1", Fingerprint: published.Fingerprint, Times: SignalTimes{PublishedAt: now.Add(-time.Hour), ReceivedAt: now},
		Kind: signal.KindWithdrawn,
	}
	if !reflect.DeepEqual(withdrawn, wantWithdrawn) {
		t.Fatalf("withdrawn = %+v, want %+v", withdrawn, wantWithdrawn)
	}
}

func TestService_Run_CursorEvery1000(t *testing.T) {
	fakes := newIngestionFakes()
	if err := NewService(&fakeConnector{items: validItems(2500)}, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(fakes.cursorWrites, []string{"c1000", "c2000", "c2500"}) {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
}

func TestService_Run_PublishFailure(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.failOnPublish = 3
	err := NewService(&fakeConnector{items: validItems(5)}, fakes, fakes, fakes, cursorInterval).Run(context.Background())
	if !errors.Is(err, errStore) || fakes.cursors[signal.SourceBluesky] != "c2" {
		t.Fatalf("error = %v, cursor = %s", err, fakes.cursors[signal.SourceBluesky])
	}
}

func TestService_Run_StartCursor(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.cursors[signal.SourceBluesky] = "c9"
	connector := &fakeConnector{}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil || connector.startCursor != "c9" || len(fakes.cursorWrites) != 0 {
		t.Fatalf("start = %s, writes = %v, error = %v", connector.startCursor, fakes.cursorWrites, err)
	}
}

func TestService_Run_CursorReadFailure(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.readError = errStore
	connector := &fakeConnector{items: validItems(1)}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); !errors.Is(err, errStore) || connector.streamCalled {
		t.Fatalf("error = %v, stream called = %v", err, connector.streamCalled)
	}
}

func TestService_Run_Canceled(t *testing.T) {
	fakes := newIngestionFakes()
	ctx, cancel := context.WithCancel(context.Background())
	connector := &fakeConnector{items: validItems(5), cancelAfter: 2, cancel: cancel}
	err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(ctx)
	if !errors.Is(err, context.Canceled) || !slices.Equal(fakes.cursorWrites, []string{"c2"}) || fakes.isWriteCanceled {
		t.Fatalf("error = %v, writes = %v, canceled write = %v", err, fakes.cursorWrites, fakes.isWriteCanceled)
	}
}

func TestService_Run_AlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fakes := newIngestionFakes()
	connector := &fakeConnector{}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(ctx); !errors.Is(err, context.Canceled) || connector.streamCalled {
		t.Fatalf("error = %v", err)
	}
}

func TestService_Run_UnknownSource(t *testing.T) {
	fakes := newIngestionFakes()
	err := NewService(&fakeConnector{name: "myspace", items: validItems(1)}, fakes, fakes, fakes, cursorInterval).Run(context.Background())
	if !errors.Is(err, signal.ErrInvalidSource) || len(fakes.published) != 0 {
		t.Fatalf("error = %v, published = %d", err, len(fakes.published))
	}
}

func TestService_Run_CursorWriteFailure(t *testing.T) {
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
			if err := NewService(&fakeConnector{items: validItems(testCase.items)}, fakes, fakes, fakes, cursorInterval).Run(context.Background()); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_Run_AwaitsEveryPublishBeforeWritingTheCursor(t *testing.T) {
	fakes := newIngestionFakes()
	if err := NewService(&fakeConnector{items: validItems(5)}, fakes, fakes, fakes, 2).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"checkpoint bluesky", "write c2", "checkpoint bluesky", "write c4", "checkpoint bluesky", "write c5"}
	if !slices.Equal(fakes.events, want) {
		t.Fatalf("events = %v, want %v", fakes.events, want)
	}
}

func TestService_Run_WithAFailedPublish_KeepsTheCursor(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.awaitError = errStore
	err := NewService(&fakeConnector{items: validItems(3)}, fakes, fakes, fakes, 2).Run(context.Background())
	if !errors.Is(err, errStore) || len(fakes.cursorWrites) != 0 {
		t.Fatalf("error = %v, cursor writes = %v", err, fakes.cursorWrites)
	}
}

func TestService_Run_WithLargeBatches_PublishesInOrderAndWritesTheCursorAtBatchEnds(t *testing.T) {
	fakes := &concurrentFakes{ingestionFakes: newIngestionFakes()}
	items := validItems(5000)
	items[10].Text, items[4321].URL = " ", "ftp://x"
	connector := &fakeConnector{items: items, batchSize: 2000}
	if err := NewService(connector, fakes, fakes, fakes, cursorInterval).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(fakes.published) != 4998 || len(connector.emitErrors) != 2 {
		t.Fatalf("published = %d, drops = %v", len(fakes.published), connector.emitErrors)
	}
	if !slices.Equal(fakes.cursorWrites, []string{"c2000", "c4000", "c5000"}) {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
	seen := map[string]bool{}
	for _, raw := range fakes.published {
		seen[raw.ExternalID] = true
	}
	if len(seen) != 4998 || seen["id11"] || seen["id4322"] {
		t.Fatalf("published %d distinct signals", len(seen))
	}
}

func TestService_Run_WithAFailedPublishInsideABatch_KeepsTheCursorBeforeTheBatch(t *testing.T) {
	fakes := &concurrentFakes{ingestionFakes: newIngestionFakes()}
	fakes.failOnPublish = 2500
	connector := &fakeConnector{items: validItems(4000), batchSize: 2000}
	err := NewService(connector, fakes, fakes, fakes, 3000).Run(context.Background())
	if !errors.Is(err, errStore) || fakes.cursors[signal.SourceBluesky] != "c2000" {
		t.Fatalf("error = %v, cursor = %s", err, fakes.cursors[signal.SourceBluesky])
	}
}

type concurrentFakes struct {
	*ingestionFakes
	mutex sync.Mutex
}

func (c *concurrentFakes) PublishRaw(ctx context.Context, raw RawSignal) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.ingestionFakes.PublishRaw(ctx, raw)
}

func TestService_Run_KeepsPublishingWhileACheckpointAwaitsItsAcknowledgement(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.holdAcks = true
	connector := &heldAckConnector{fakes: fakes, items: validItems(6)}
	done := make(chan error, 1)
	go func() { done <- NewService(connector, fakes, fakes, fakes, 2).Run(context.Background()) }()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(connector.publishedBeforeFirstWrite, []int{2, 4, 6}) {
		t.Fatalf("published before the first cursor write = %v", connector.publishedBeforeFirstWrite)
	}
	if !slices.Equal(fakes.cursorWrites, []string{"c2", "c4", "c6"}) {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
}

type heldAckConnector struct {
	fakes                     *ingestionFakes
	items                     []SourceItem
	publishedBeforeFirstWrite []int
}

func (h *heldAckConnector) Name() string   { return signal.SourceBluesky }
func (h *heldAckConnector) Source() string { return signal.SourceBluesky }

func (h *heldAckConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []SourceItem) error) error {
	for start := 0; start < len(h.items); start += 2 {
		if err := emit(ctx, h.items[start:start+2]); err != nil {
			return err
		}
		if len(h.fakes.cursorWrites) == 0 {
			h.publishedBeforeFirstWrite = append(h.publishedBeforeFirstWrite, len(h.fakes.published))
		}
	}
	for _, acknowledged := range h.fakes.held {
		acknowledged <- nil
	}
	return nil
}

func TestService_Run_WithAFailedAcknowledgement_StopsBeforeWritingThatCursor(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.holdAcks = true
	connector := &failedAckConnector{fakes: fakes, items: validItems(4)}
	err := NewService(connector, fakes, fakes, fakes, 2).Run(context.Background())
	if !errors.Is(err, errStore) || !slices.Equal(fakes.cursorWrites, []string{"c2"}) {
		t.Fatalf("error = %v, cursor writes = %v", err, fakes.cursorWrites)
	}
}

type failedAckConnector struct {
	fakes *ingestionFakes
	items []SourceItem
}

func (f *failedAckConnector) Name() string   { return signal.SourceBluesky }
func (f *failedAckConnector) Source() string { return signal.SourceBluesky }

func (f *failedAckConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []SourceItem) error) error {
	for start := 0; start < len(f.items); start += 2 {
		if err := emit(ctx, f.items[start:start+2]); err != nil {
			return err
		}
	}
	f.fakes.held[0] <- nil
	f.fakes.held[1] <- errStore
	return nil
}

type sourcedConnector struct {
	fakeConnector
	source string
}

func (c *sourcedConnector) Source() string {
	return c.source
}

func TestNewServices_KeepsOnlyEnabledSourcesInOrder(t *testing.T) {
	fakes := newIngestionFakes()
	bluesky, github := &fakeConnector{name: "bluesky"}, &fakeConnector{name: "github"}
	greenhouse := &sourcedConnector{fakeConnector: fakeConnector{name: "greenhouse"}, source: signal.SourceDocument}
	lever := &sourcedConnector{fakeConnector: fakeConnector{name: "lever"}, source: signal.SourceDocument}
	available := []Connector{bluesky, greenhouse, github, lever}
	services := NewServices(available, []string{signal.SourceDocument, "bluesky", "mastodon"}, ServiceDependencies{Publisher: fakes, Cursors: fakes, Clock: fakes, CursorInterval: cursorInterval})
	if len(services) != 3 || services[0].connector != greenhouse || services[1].connector != lever || services[2].connector != bluesky {
		t.Fatalf("services = %+v", services)
	}
}

func TestService_Name_IsTheConnectorName(t *testing.T) {
	fakes := newIngestionFakes()
	connector := &canceledWaitConnector{fakes: fakes}
	if name := NewService(connector, fakes, fakes, fakes, cursorInterval).Name(); name != signal.SourceBluesky {
		t.Fatalf("name = %q, want %q", name, signal.SourceBluesky)
	}
}

func TestService_Run_WhenCanceledWhileWaitingForAcknowledgements_WritesTheAcknowledgedCursorsOnTheWayOut(t *testing.T) {
	fakes := newIngestionFakes()
	fakes.holdAcks = true
	connector := &canceledWaitConnector{fakes: fakes, items: validItems(maximumPendingCheckpoints + 1)}
	err := NewService(connector, fakes, fakes, fakes, 1).Run(context.Background())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want the cancellation", err)
	}
	if len(fakes.cursorWrites) != len(connector.items) || fakes.cursorWrites[len(fakes.cursorWrites)-1] != "c9" {
		t.Fatalf("cursor writes = %v", fakes.cursorWrites)
	}
}

type canceledWaitConnector struct {
	fakes *ingestionFakes
	items []SourceItem
}

func (c *canceledWaitConnector) Name() string   { return signal.SourceBluesky }
func (c *canceledWaitConnector) Source() string { return signal.SourceBluesky }

func (c *canceledWaitConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []SourceItem) error) error {
	if err := emit(ctx, nil); err != nil {
		return err
	}
	for _, item := range c.items[:len(c.items)-1] {
		if err := emit(ctx, []SourceItem{item}); err != nil {
			return err
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err := emit(canceled, c.items[len(c.items)-1:])
	for _, acknowledged := range c.fakes.held {
		acknowledged <- nil
	}
	return err
}
