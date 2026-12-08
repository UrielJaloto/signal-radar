package matching

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/match"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var (
	now        = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	receivedAt = time.Date(2026, 1, 2, 3, 0, 42, 0, time.UTC)
	errStore   = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "redis unavailable" }
func (unavailableError) Unavailable() bool { return true }

type matchingFakes struct {
	watches      map[WatchKey]watch.Watch
	matcher      match.Matcher
	replacements int
	published    []MatchedSignal
	increments   []trend.Increment
	publishError error
	trendError   error
}

func newMatchingFakes() *matchingFakes {
	return &matchingFakes{watches: map[WatchKey]watch.Watch{}}
}

func (m *matchingFakes) ApplyWatches(upserts []watch.Watch, removals []WatchKey) []watch.Watch {
	for _, upsert := range upserts {
		m.watches[WatchKey{TenantID: upsert.TenantID(), WatchID: upsert.ID()}] = upsert
	}
	for _, removal := range removals {
		delete(m.watches, removal)
	}
	return slices.Collect(maps.Values(m.watches))
}

func (m *matchingFakes) ReplaceMatcher(matcher match.Matcher) {
	m.matcher = matcher
	m.replacements++
}

func (m *matchingFakes) Matcher() match.Matcher { return m.matcher }

func (m *matchingFakes) PublishMatched(_ context.Context, matched []MatchedSignal) error {
	if m.publishError != nil {
		return m.publishError
	}
	m.published = append(m.published, matched...)
	return nil
}

func (m *matchingFakes) IncrementBuckets(_ context.Context, increments []trend.Increment) error {
	if m.trendError != nil {
		return m.trendError
	}
	m.increments = append(m.increments, increments...)
	return nil
}

func (m *matchingFakes) Now() time.Time { return now }

func newService(fakes *matchingFakes) *Service {
	return NewService(fakes, fakes, fakes, fakes)
}

func goChange(tenantID, watchID string) WatchChange {
	return WatchChange{TenantID: tenantID, WatchID: watchID, Name: "Go", Query: "golang", Sources: []string{signal.SourceBluesky}, IsEnabled: true}
}

func rawSignal(externalID, text string) RawSignal {
	return RawSignal{
		Source: signal.SourceBluesky, ExternalID: externalID, Fingerprint: signal.CalculateFingerprint(signal.SourceBluesky, externalID),
		URL: "https://bsky.app/p/" + externalID, Text: text, Times: SignalTimes{PublishedAt: now.Add(time.Hour), ReceivedAt: receivedAt},
	}
}

func TestService_MatchBatch_OneRecordPerSignal(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t2", "w2"), goChange("t1", "w1b"), goChange("t1", "w1a")})
	report, err := service.MatchBatch(context.Background(), []RawSignal{rawSignal("s1", "learning golang today")})
	if err != nil || report.MatchedCount != 1 || len(fakes.published) != 1 {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
	matches := fakes.published[0].Matches
	if len(matches) != 2 || matches[0].TenantID != "t1" || !slices.Equal(matches[0].WatchIDs, []string{"w1a", "w1b"}) || !fakes.published[0].MatchedAt.Equal(now) {
		t.Fatalf("matches = %+v", matches)
	}
}

func TestService_MatchBatch_NoWatches(t *testing.T) {
	fakes := newMatchingFakes()
	report, err := newService(fakes).MatchBatch(context.Background(), []RawSignal{rawSignal("s1", "golang")})
	if err != nil || report.MatchedCount != 0 || len(fakes.published) != 0 || len(fakes.increments) != 0 {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
}

func TestService_MatchBatch_TrendIncrements(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	batch := []RawSignal{rawSignal("s1", "golang a"), rawSignal("s2", "golang b"), rawSignal("s3", "golang c")}
	if _, err := service.MatchBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	fingerprints := map[string]bool{}
	for _, increment := range fakes.increments {
		fingerprints[increment.Fingerprint] = true
		if !increment.Minute.Equal(receivedAt.Truncate(time.Minute)) || increment.TenantID != "t1" || increment.WatchID != "w1" {
			t.Fatalf("increment = %+v", increment)
		}
	}
	if len(fakes.increments) != 3 || len(fingerprints) != 3 {
		t.Fatalf("increments = %+v", fakes.increments)
	}
}

func TestService_MatchBatch_InvalidRecords(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	invalid := rawSignal("s2", "golang")
	invalid.URL = "not a url"
	report, err := service.MatchBatch(context.Background(), []RawSignal{rawSignal("s1", "golang"), invalid, rawSignal("s3", "golang")})
	if err != nil || len(report.InvalidRecords) != 1 || report.InvalidRecords[0].ExternalID != "s2" || report.MatchedCount != 2 {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
}

func TestService_MatchBatch_PublishFailure(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	fakes.publishError = errStore
	if _, err := service.MatchBatch(context.Background(), []RawSignal{rawSignal("s1", "golang")}); !errors.Is(err, errStore) || len(fakes.increments) != 0 {
		t.Fatalf("error = %v, increments = %d", err, len(fakes.increments))
	}
}

func TestService_MatchBatch_TrendFailure(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	fakes.trendError = unavailableError{}
	_, err := service.MatchBatch(context.Background(), []RawSignal{rawSignal("s1", "golang")})
	var unavailable interface{ Unavailable() bool }
	if !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want an unavailable error", err)
	}
}

func TestService_MatchBatch_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := newService(newMatchingFakes()).MatchBatch(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want %v", err, context.Canceled)
	}
}

func TestService_ApplyWatchChanges_Cases(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	invalid := goChange("t1", "w3")
	invalid.Query = "a"
	if skipped := service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1"), goChange("t1", "w2"), invalid}); skipped != 1 || len(fakes.watches) != 2 || fakes.matcher.WatchCount() != 2 {
		t.Fatalf("skipped = %d, watches = %d", skipped, len(fakes.watches))
	}
	deleted := goChange("t1", "w1")
	deleted.IsDeleted = true
	service.ApplyWatchChanges([]WatchChange{deleted})
	disabled := goChange("t1", "w2")
	disabled.IsEnabled = false
	service.ApplyWatchChanges([]WatchChange{disabled})
	if len(fakes.watches) != 0 || fakes.matcher.WatchCount() != 0 {
		t.Fatalf("watches = %d", len(fakes.watches))
	}
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	if len(fakes.watches) != 1 || fakes.matcher.WatchCount() != 1 || fakes.replacements != 5 {
		t.Fatalf("watches = %d, replacements = %d", len(fakes.watches), fakes.replacements)
	}
}

func TestService_ApplyWatchChanges_WithSeveralChangesOfOneWatchInABatch_KeepsTheLatest(t *testing.T) {
	deleted := goChange("t1", "w1")
	deleted.IsDeleted = true
	cases := []struct {
		name    string
		changes []WatchChange
		want    int
	}{
		{name: "created then deleted", changes: []WatchChange{goChange("t1", "w1"), deleted}, want: 0},
		{name: "deleted then created", changes: []WatchChange{deleted, goChange("t1", "w1")}, want: 1},
		{name: "created deleted created", changes: []WatchChange{goChange("t1", "w1"), deleted, goChange("t1", "w1")}, want: 1},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newMatchingFakes()
			service := newService(fakes)
			service.ApplyWatchChanges(testCase.changes)
			if len(fakes.watches) != testCase.want || fakes.matcher.WatchCount() != testCase.want {
				t.Fatalf("watches = %d, matcher = %d, want %d", len(fakes.watches), fakes.matcher.WatchCount(), testCase.want)
			}
		})
	}
}

func TestService_MatchBatch_WithABatchSpreadOverManyChunks_KeepsTheBatchOrder(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	batch := make([]RawSignal, 0, 10*minimumChunkSize)
	for index := range cap(batch) {
		text := "nothing here"
		if index%3 == 0 {
			text = "golang " + strconv.Itoa(index)
		}
		batch = append(batch, rawSignal("s"+strconv.Itoa(index), text))
	}
	batch[7].URL = "not a url"
	report, err := service.MatchBatch(context.Background(), batch)
	if err != nil || report.MatchedCount != len(fakes.published) || len(report.InvalidRecords) != 1 || report.InvalidRecords[0].ExternalID != "s7" {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
	for position, matched := range fakes.published {
		if want := "s" + strconv.Itoa(position*3); matched.Signal.ExternalID != want {
			t.Fatalf("published[%d] = %s, want %s", position, matched.Signal.ExternalID, want)
		}
	}
	if len(fakes.published) != (cap(batch)+2)/3 || len(fakes.increments) != len(fakes.published) {
		t.Fatalf("published %d, increments %d", len(fakes.published), len(fakes.increments))
	}
}

func TestService_MatchBatch_ForwardsWithdrawals(t *testing.T) {
	fakes := newMatchingFakes()
	service := newService(fakes)
	service.ApplyWatchChanges([]WatchChange{goChange("t1", "w1")})
	withdrawal := RawSignal{Source: signal.SourceDocument, Fingerprint: "fp-gone", Kind: signal.KindWithdrawn}
	broken := RawSignal{Source: signal.SourceDocument, Kind: signal.KindWithdrawn}
	report, err := service.MatchBatch(context.Background(), []RawSignal{withdrawal, broken})
	if err != nil || report.MatchedCount != 1 || len(report.InvalidRecords) != 1 || len(fakes.increments) != 0 {
		t.Fatalf("report = %+v, error = %v", report, err)
	}
	forwarded := fakes.published[0]
	if forwarded.Signal.Fingerprint != "fp-gone" || len(forwarded.Matches) != 0 || !forwarded.MatchedAt.Equal(now) {
		t.Fatalf("forwarded = %+v", forwarded)
	}
}
