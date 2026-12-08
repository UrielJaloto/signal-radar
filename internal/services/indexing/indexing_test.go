package indexing

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var (
	now      = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	errStore = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "database unavailable" }
func (unavailableError) Unavailable() bool { return true }

type indexingFakes struct {
	inserted      []StoredSignal
	insertError   error
	searchResult  []StoredSignal
	searchError   error
	lastSearch    SearchQuery
	searchInRun   bool
	runTenant     string
	isInRun       bool
	deleteBatches []int
	cutoffs       []time.Time
	deleteError   error
	withdrawn     []string
	withdrawError error
	changes       []StatusChange
	isChangeFound bool
	changeError   error
}

func (i *indexingFakes) WithdrawSignals(_ context.Context, fingerprints []string) (int, error) {
	i.withdrawn = append(i.withdrawn, fingerprints...)
	return len(fingerprints), i.withdrawError
}

func (i *indexingFakes) UpdateStatus(_ context.Context, change StatusChange) (bool, error) {
	i.changes = append(i.changes, change)
	return i.isChangeFound, i.changeError
}

func (i *indexingFakes) InsertSignals(_ context.Context, signals []StoredSignal) (int, error) {
	if i.insertError != nil {
		return 0, i.insertError
	}
	i.inserted = append(i.inserted, signals...)
	return len(signals), nil
}

func (i *indexingFakes) SearchSignals(_ context.Context, query SearchQuery) ([]StoredSignal, error) {
	i.lastSearch, i.searchInRun = query, i.isInRun
	return i.searchResult, i.searchError
}

func (i *indexingFakes) SummarizeSignals(context.Context, SummaryQuery) (Summary, error) {
	return Summary{BySource: map[string]int64{signal.SourceBluesky: 2}}, i.searchError
}

func (i *indexingFakes) DeleteOlderThan(_ context.Context, before time.Time, _ int) (int, error) {
	i.cutoffs = append(i.cutoffs, before)
	if i.deleteError != nil {
		return 0, i.deleteError
	}
	deleted := i.deleteBatches[0]
	i.deleteBatches = i.deleteBatches[1:]
	return deleted, nil
}

func (i *indexingFakes) Run(ctx context.Context, tenantID string, work func(context.Context) error) error {
	i.runTenant, i.isInRun = tenantID, true
	defer func() { i.isInRun = false }()
	return work(ctx)
}

func (i *indexingFakes) Now() time.Time { return now }

func newService(fakes *indexingFakes) *Service {
	return NewService(Settings{ContentKeyStopWords: []string{"inc"}}, fakes, fakes, fakes)
}

func enrichedRecord(externalID, text string) EnrichedSignal {
	return EnrichedSignal{
		TenantID: "t1", WatchIDs: []string{"w1"},
		Signal: RawSignal{
			Source: signal.SourceBluesky, ExternalID: externalID, Fingerprint: signal.CalculateFingerprint(signal.SourceBluesky, externalID),
			URL: "https://bsky.app/p/" + externalID, Language: "en", Text: text, Times: SignalTimes{PublishedAt: now, ReceivedAt: now},
		},
		Classification: Classification{Topics: []string{"go"}, Sentiment: signal.SentimentNeutral, Summary: "About Go.", Language: "en", ClassifiedAt: now},
	}
}

func storedSignals(count int) []StoredSignal {
	stored := make([]StoredSignal, 0, count)
	for index := range count {
		stored = append(stored, StoredSignal{Fingerprint: "f" + strconv.Itoa(index), PublishedAt: now.Add(-time.Duration(index) * time.Minute)})
	}
	return stored
}

func TestService_StoreBatch_Cases(t *testing.T) {
	invalid := enrichedRecord("x4", "go")
	invalid.Classification.Sentiment = "angry"
	valid := []EnrichedSignal{enrichedRecord("x1", "go"), enrichedRecord("x2", "go"), enrichedRecord("x3", "go")}
	cases := []struct {
		name        string
		records     []EnrichedSignal
		insertError error
		report      StoreReport
		err         error
	}{
		{name: "3 valid", records: valid, report: StoreReport{Inserted: 3}},
		{name: "1 invalid", records: []EnrichedSignal{invalid}, report: StoreReport{Skipped: 1}},
		{name: "invalid raw signal", records: []EnrichedSignal{{Classification: valid[0].Classification}}, report: StoreReport{Skipped: 1}},
		{name: "repository error", records: valid, insertError: errStore, err: errStore},
		{name: "repository unavailable", records: valid, insertError: unavailableError{}, err: unavailableError{}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := &indexingFakes{insertError: testCase.insertError}
			report, err := newService(fakes).StoreBatch(context.Background(), testCase.records)
			if !errors.Is(err, testCase.err) || report != testCase.report {
				t.Fatalf("report = %+v, error = %v", report, err)
			}
			var unavailable interface{ Unavailable() bool }
			if testCase.insertError == (unavailableError{}) && !errors.As(err, &unavailable) {
				t.Fatalf("error = %v, want an unavailable error", err)
			}
		})
	}
}

func TestService_StoreBatch_FoldedText(t *testing.T) {
	fakes := &indexingFakes{}
	if _, err := newService(fakes).StoreBatch(context.Background(), []EnrichedSignal{enrichedRecord("x1", "I like C++!")}); err != nil {
		t.Fatal(err)
	}
	if fakes.inserted[0].FoldedText != "i like cplusplus" || fakes.inserted[0].Topics[0] != "go" {
		t.Fatalf("stored = %+v", fakes.inserted[0])
	}
}

func TestService_Search_RunsInTenantScope(t *testing.T) {
	fakes := &indexingFakes{searchResult: storedSignals(2)}
	if _, err := newService(fakes).Search(context.Background(), SearchInput{TenantID: "t1", Query: "golang"}); err != nil {
		t.Fatal(err)
	}
	if !fakes.searchInRun || fakes.runTenant != "t1" || fakes.lastSearch.TenantID != "t1" || fakes.lastSearch.Limit != page.DefaultLimit {
		t.Fatalf("in run = %v, tenant = %s, query = %+v", fakes.searchInRun, fakes.runTenant, fakes.lastSearch)
	}
}

func TestService_Search_Cases(t *testing.T) {
	full := storedSignals(2)
	expected, _ := page.NewCursor(full[1].PublishedAt, full[1].Fingerprint)
	cases := []struct {
		name   string
		input  SearchInput
		result []StoredSignal
		cursor string
		err    error
	}{
		{name: "no tenant", input: SearchInput{Query: "go"}, err: ErrMissingTenant},
		{name: "page full returns next cursor", input: SearchInput{TenantID: "t1", Limit: 2}, result: full, cursor: expected.Encode()},
		{name: "partial page no cursor", input: SearchInput{TenantID: "t1", Limit: 3}, result: full},
		{name: "invalid query", input: SearchInput{TenantID: "t1", Query: "a"}, err: watch.ErrInvalidQuery},
		{name: "invalid limit", input: SearchInput{TenantID: "t1", Limit: 101}, err: page.ErrInvalidLimit},
		{name: "last item without id", input: SearchInput{TenantID: "t1", Limit: 1}, result: []StoredSignal{{PublishedAt: now}}, err: page.ErrInvalidCursor},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			output, err := newService(&indexingFakes{searchResult: testCase.result}).Search(context.Background(), testCase.input)
			if !errors.Is(err, testCase.err) || output.NextCursor != testCase.cursor {
				t.Fatalf("output = %+v, error = %v", output, err)
			}
		})
	}
}

func TestService_Search_RepositoryFailure(t *testing.T) {
	if _, err := newService(&indexingFakes{searchError: errStore}).Search(context.Background(), SearchInput{TenantID: "t1"}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_PurgeExpired_Loops(t *testing.T) {
	fakes := &indexingFakes{deleteBatches: []int{5000, 5000, 12}}
	total, err := newService(fakes).PurgeExpired(context.Background())
	if err != nil || total != 10012 || len(fakes.cutoffs) != 3 || !fakes.cutoffs[0].Equal(now.Add(-90*24*time.Hour)) {
		t.Fatalf("total = %d, error = %v, cutoffs = %v", total, err, fakes.cutoffs)
	}
	if _, err := newService(&indexingFakes{deleteError: errStore}).PurgeExpired(context.Background()); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_Summarize_Cases(t *testing.T) {
	cases := []struct {
		name        string
		input       SummaryInput
		searchError error
		err         error
	}{
		{name: "valid", input: SummaryInput{TenantID: "t1", WatchID: "w1"}},
		{name: "missing watch id", input: SummaryInput{TenantID: "t1"}, err: ErrMissingWatch},
		{name: "missing tenant", input: SummaryInput{WatchID: "w1"}, err: ErrMissingTenant},
		{name: "repository error", input: SummaryInput{TenantID: "t1", WatchID: "w1"}, searchError: errStore, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			summary, err := newService(&indexingFakes{searchError: testCase.searchError}).Summarize(context.Background(), testCase.input)
			if !errors.Is(err, testCase.err) || (err == nil && summary.BySource[signal.SourceBluesky] != 2) {
				t.Fatalf("summary = %+v, error = %v", summary, err)
			}
		})
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	service := newService(&indexingFakes{})
	calls := []func() error{
		func() error { _, err := service.StoreBatch(ctx, nil); return err },
		func() error { _, err := service.Search(ctx, SearchInput{TenantID: "t1"}); return err },
		func() error {
			_, err := service.Summarize(ctx, SummaryInput{TenantID: "t1", WatchID: "w1"})
			return err
		},
		func() error { _, err := service.PurgeExpired(ctx); return err },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
}

func TestIndexingService_StoreBatch_ContentKeyAndWithdrawals(t *testing.T) {
	fakes := &indexingFakes{}
	posting := enrichedRecord("greenhouse:acme:1", "Acme Inc Go Engineer")
	posting.Signal.Source = signal.SourceDocument
	posting.Signal.Attributes = map[string]string{signal.AttributeOrganization: "Acme Inc", signal.AttributeTitle: "Go Engineer"}
	withdrawal := EnrichedSignal{Signal: RawSignal{Fingerprint: "fp-gone", Kind: signal.KindWithdrawn}}
	report, err := newService(fakes).StoreBatch(context.Background(), []EnrichedSignal{posting, withdrawal})
	if err != nil || report != (StoreReport{Inserted: 1, Withdrawn: 1}) {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
	stored := fakes.inserted[0]
	if stored.ContentKey != "acme|go engineer" || stored.SourceID != "greenhouse" || stored.Attributes[signal.AttributeTitle] != "Go Engineer" {
		t.Fatalf("stored = %+v", stored)
	}
	if len(fakes.withdrawn) != 1 || fakes.withdrawn[0] != "fp-gone" {
		t.Fatalf("withdrawn = %v", fakes.withdrawn)
	}
	fakes.withdrawError = errStore
	if _, err := newService(fakes).StoreBatch(context.Background(), []EnrichedSignal{withdrawal}); !errors.Is(err, errStore) {
		t.Fatalf("withdraw error = %v", err)
	}
}

func TestIndexingService_ChangeStatus_Cases(t *testing.T) {
	cases := []struct {
		name    string
		change  StatusChange
		isFound bool
		failure error
		want    error
	}{
		{name: "done", change: StatusChange{TenantID: "t1", Fingerprint: "fp", Status: signal.StatusDone}, isFound: true},
		{name: "archived", change: StatusChange{TenantID: "t1", Fingerprint: "fp", Status: "archived"}, want: ErrInvalidStatus},
		{name: "withdrawn is not settable", change: StatusChange{TenantID: "t1", Fingerprint: "fp", Status: signal.StatusWithdrawn}, want: ErrInvalidStatus},
		{name: "unknown", change: StatusChange{TenantID: "t1", Fingerprint: "ghost", Status: signal.StatusNew}, want: ErrSignalNotFound},
		{name: "missing tenant", change: StatusChange{Fingerprint: "fp", Status: signal.StatusNew}, want: ErrMissingTenant},
		{name: "store failure", change: StatusChange{TenantID: "t1", Fingerprint: "fp", Status: signal.StatusDismissed}, failure: errStore, want: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := &indexingFakes{isChangeFound: testCase.isFound, changeError: testCase.failure}
			err := newService(fakes).ChangeStatus(context.Background(), testCase.change)
			if !errors.Is(err, testCase.want) || (testCase.want == nil && err != nil) {
				t.Fatalf("error = %v, want %v", err, testCase.want)
			}
			if testCase.want == nil && (fakes.runTenant != "t1" || fakes.changes[0] != testCase.change) {
				t.Fatalf("changes = %+v", fakes.changes)
			}
		})
	}
}
