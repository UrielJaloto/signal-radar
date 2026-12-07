package enrichment

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

var (
	now      = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	errStore = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "redis unavailable" }
func (unavailableError) Unavailable() bool { return true }

type enrichmentFakes struct {
	cached          map[string]ClassificationResponse
	leases          map[string]string
	tokenSequence   int
	claimError      error
	storeError      error
	releaseError    error
	released        []string
	classifierCalls int
	classifierError error
	response        ClassificationResponse
	published       []EnrichedSignal
	publishError    error
	deadLetters     []DeadLetter
	deadLetterError error
	events          []string
}

func newEnrichmentFakes() *enrichmentFakes {
	return &enrichmentFakes{
		cached: map[string]ClassificationResponse{}, leases: map[string]string{},
		response: ClassificationResponse{Topics: []string{"Go"}, Sentiment: signal.SentimentNeutral, Summary: "A Go post.", Language: "en", Classifier: "openai/qwen"},
	}
}

func (e *enrichmentFakes) ClaimClassification(_ context.Context, contentKey string, _ time.Duration) (Claim, error) {
	if e.claimError != nil {
		return Claim{}, e.claimError
	}
	if result, isCached := e.cached[contentKey]; isCached {
		return Claim{IsCached: true, Classification: result}, nil
	}
	if _, isLeased := e.leases[contentKey]; isLeased {
		return Claim{}, ErrClassificationInProgress
	}
	e.tokenSequence++
	token := "token-" + strconv.Itoa(e.tokenSequence)
	e.leases[contentKey] = token
	return Claim{LeaseToken: token}, nil
}

func (e *enrichmentFakes) StoreClassification(_ context.Context, contentKey, leaseToken string, result ClassificationResponse) error {
	if e.storeError != nil {
		return e.storeError
	}
	e.events = append(e.events, "store "+leaseToken)
	e.cached[contentKey] = result
	delete(e.leases, contentKey)
	return nil
}

func (e *enrichmentFakes) ReleaseClaim(_ context.Context, contentKey, leaseToken string) error {
	if e.releaseError != nil {
		return e.releaseError
	}
	e.released = append(e.released, leaseToken)
	delete(e.leases, contentKey)
	return nil
}

func (e *enrichmentFakes) Classify(context.Context, ClassificationRequest) (ClassificationResponse, error) {
	e.classifierCalls++
	return e.response, e.classifierError
}

func (e *enrichmentFakes) PublishEnriched(_ context.Context, enriched []EnrichedSignal) error {
	if e.publishError != nil {
		return e.publishError
	}
	e.events = append(e.events, "publish")
	e.published = append(e.published, enriched...)
	return nil
}

func (e *enrichmentFakes) PublishDeadLetter(_ context.Context, letter DeadLetter) error {
	if e.deadLetterError != nil {
		return e.deadLetterError
	}
	e.deadLetters = append(e.deadLetters, letter)
	return nil
}

func (e *enrichmentFakes) Now() time.Time { return now }

func newService(fakes *enrichmentFakes) *Service {
	return NewService(Dependencies{Cache: fakes, Classifier: fakes, Publisher: fakes, DeadLetters: fakes, Clock: fakes}, EnrichmentSettings{Lease: 510 * time.Second})
}

func matchedRecord(source string, tenants int) MatchedSignal {
	matches := make([]TenantMatch, 0, tenants)
	for index := range tenants {
		matches = append(matches, TenantMatch{TenantID: "t" + strconv.Itoa(index+1), WatchIDs: []string{"w1"}})
	}
	return MatchedSignal{
		Version: 1, Signal: RawSignal{Source: source, ExternalID: "x1", Language: "en", Text: "Learning Go generics"},
		Matches: matches, MatchedAt: now,
	}
}

func contentKeyOf(record MatchedSignal) string {
	return buildContentKey(record.Signal.Language, record.Signal.Text)
}

func TestService_Enrich_ClassifiesOnceAndFansOut(t *testing.T) {
	fakes := newEnrichmentFakes()
	outcome, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 3))
	if err != nil || outcome != OutcomeEnriched || fakes.classifierCalls != 1 || len(fakes.published) != 3 {
		t.Fatalf("outcome = %s, error = %v, calls = %d, published = %d", outcome, err, fakes.classifierCalls, len(fakes.published))
	}
	if len(fakes.events) != 2 || fakes.events[0] != "store token-1" || fakes.events[1] != "publish" {
		t.Fatalf("events = %v", fakes.events)
	}
	stored := fakes.published[2].Classification
	if stored.Topics[0] != "go" || !stored.ClassifiedAt.Equal(now) || fakes.published[2].TenantID != "t3" {
		t.Fatalf("enriched = %+v", fakes.published[2])
	}
}

func TestService_Enrich_SameContentTwoSources(t *testing.T) {
	fakes := newEnrichmentFakes()
	service := newService(fakes)
	bluesky, feed := matchedRecord(signal.SourceBluesky, 1), matchedRecord(signal.SourceFeed, 1)
	if contentKeyOf(bluesky) != contentKeyOf(feed) || len(contentKeyOf(feed)) != 64 {
		t.Fatalf("keys = %s, %s", contentKeyOf(bluesky), contentKeyOf(feed))
	}
	_, _ = service.Enrich(context.Background(), bluesky)
	if outcome, err := service.Enrich(context.Background(), feed); err != nil || outcome != OutcomeCached || fakes.classifierCalls != 1 {
		t.Fatalf("outcome = %s, error = %v, calls = %d", outcome, err, fakes.classifierCalls)
	}
}

func TestService_Enrich_LeaseLost(t *testing.T) {
	fakes := newEnrichmentFakes()
	fakes.storeError = ErrLeaseLost
	if _, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 1)); !errors.Is(err, ErrLeaseLost) || len(fakes.published) != 0 {
		t.Fatalf("error = %v, published = %d", err, len(fakes.published))
	}
}

func TestService_Enrich_UsesCache(t *testing.T) {
	fakes := newEnrichmentFakes()
	record := matchedRecord(signal.SourceBluesky, 3)
	fakes.cached[contentKeyOf(record)] = fakes.response
	outcome, err := newService(fakes).Enrich(context.Background(), record)
	if err != nil || outcome != OutcomeCached || fakes.classifierCalls != 0 || len(fakes.published) != 3 {
		t.Fatalf("outcome = %s, error = %v, calls = %d", outcome, err, fakes.classifierCalls)
	}
}

func TestService_Enrich_LeaseHeldElsewhere(t *testing.T) {
	fakes := newEnrichmentFakes()
	record := matchedRecord(signal.SourceBluesky, 1)
	fakes.leases[contentKeyOf(record)] = "other"
	if _, err := newService(fakes).Enrich(context.Background(), record); !errors.Is(err, ErrClassificationInProgress) || len(fakes.published) != 0 {
		t.Fatalf("error = %v", err)
	}
}

func TestService_Enrich_CrashAfterClaim(t *testing.T) {
	fakes := newEnrichmentFakes()
	service := newService(fakes)
	record := matchedRecord(signal.SourceBluesky, 1)
	fakes.publishError = errStore
	fakes.storeError = errStore
	_, _ = service.Enrich(context.Background(), record)
	delete(fakes.leases, contentKeyOf(record))
	fakes.publishError, fakes.storeError = nil, nil
	if outcome, err := service.Enrich(context.Background(), record); err != nil || outcome != OutcomeEnriched || fakes.classifierCalls != 2 {
		t.Fatalf("outcome = %s, error = %v, calls = %d", outcome, err, fakes.classifierCalls)
	}
}

func TestService_Enrich_BreakerOpen(t *testing.T) {
	fakes := newEnrichmentFakes()
	fakes.classifierError = ErrClassifierUnavailable
	_, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 1))
	if !errors.Is(err, ErrClassifierUnavailable) || len(fakes.released) != 1 || fakes.released[0] != "token-1" || len(fakes.published) != 0 {
		t.Fatalf("error = %v, released = %v", err, fakes.released)
	}
}

func TestService_Enrich_FinalFailure(t *testing.T) {
	fakes := newEnrichmentFakes()
	fakes.classifierError = &ClassificationFailure{Attempts: 5, Cause: errStore}
	outcome, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 1))
	if err != nil || outcome != OutcomeDeadLettered || fakes.deadLetters[0].Attempts != 5 || len(fakes.released) != 1 {
		t.Fatalf("outcome = %s, error = %v, letters = %+v", outcome, err, fakes.deadLetters)
	}
	if !errors.Is(fakes.classifierError, errStore) || fakes.deadLetters[0].Reason != "classification failed after 5 attempts: store failed" {
		t.Fatalf("reason = %s", fakes.deadLetters[0].Reason)
	}
}

func TestService_Enrich_InvalidClassification(t *testing.T) {
	fakes := newEnrichmentFakes()
	fakes.response.Sentiment = "angry"
	outcome, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 1))
	if err != nil || outcome != OutcomeDeadLettered || len(fakes.deadLetters) != 1 || len(fakes.cached) != 0 {
		t.Fatalf("outcome = %s, error = %v", outcome, err)
	}
}

func TestService_Enrich_PublishFailure(t *testing.T) {
	fakes := newEnrichmentFakes()
	fakes.publishError = errStore
	record := matchedRecord(signal.SourceBluesky, 1)
	if _, err := newService(fakes).Enrich(context.Background(), record); !errors.Is(err, errStore) {
		t.Fatalf("error = %v", err)
	}
	if _, isCached := fakes.cached[contentKeyOf(record)]; !isCached {
		t.Fatal("classification not cached")
	}
}

func TestService_Enrich_UnsupportedVersion(t *testing.T) {
	fakes := newEnrichmentFakes()
	record := matchedRecord(signal.SourceBluesky, 1)
	record.Version = 2
	outcome, err := newService(fakes).Enrich(context.Background(), record)
	if err != nil || outcome != OutcomeDeadLettered || fakes.deadLetters[0].Reason != "unsupported version 2" || fakes.classifierCalls != 0 {
		t.Fatalf("outcome = %s, error = %v", outcome, err)
	}
}

func TestService_Enrich_CacheFailure(t *testing.T) {
	fakes := newEnrichmentFakes()
	fakes.claimError = unavailableError{}
	_, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 1))
	var unavailable interface{ Unavailable() bool }
	if !errors.As(err, &unavailable) || fakes.classifierCalls != 0 {
		t.Fatalf("error = %v, calls = %d", err, fakes.classifierCalls)
	}
}

func TestService_Enrich_Failures(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(fakes *enrichmentFakes)
	}{
		{name: "release fails", prepare: func(fakes *enrichmentFakes) {
			fakes.classifierError, fakes.releaseError = ErrClassifierUnavailable, errStore
		}},
		{name: "dead letter fails", prepare: func(fakes *enrichmentFakes) {
			fakes.response.Sentiment, fakes.deadLetterError = "angry", errStore
		}},
		{name: "unexpected classifier error", prepare: func(fakes *enrichmentFakes) { fakes.classifierError = errStore }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newEnrichmentFakes()
			testCase.prepare(fakes)
			if _, err := newService(fakes).Enrich(context.Background(), matchedRecord(signal.SourceBluesky, 1)); !errors.Is(err, errStore) {
				t.Fatalf("error = %v, want %v", err, errStore)
			}
		})
	}
}

func TestService_Enrich_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fakes := newEnrichmentFakes()
	if _, err := newService(fakes).Enrich(ctx, matchedRecord(signal.SourceBluesky, 1)); !errors.Is(err, context.Canceled) || len(fakes.leases) != 0 {
		t.Fatalf("error = %v", err)
	}
}

func TestService_Enrich_PassesWithdrawalsThrough(t *testing.T) {
	fakes := newEnrichmentFakes()
	record := MatchedSignal{Version: 1, Signal: RawSignal{Source: signal.SourceDocument, Fingerprint: "fp-gone", Kind: signal.KindWithdrawn}, MatchedAt: now}
	outcome, err := newService(fakes).Enrich(context.Background(), record)
	if err != nil || outcome != OutcomeWithdrawn || fakes.classifierCalls != 0 || len(fakes.published) != 1 {
		t.Fatalf("outcome = %s, error = %v, published = %+v", outcome, err, fakes.published)
	}
	if forwarded := fakes.published[0]; forwarded.TenantID != "" || forwarded.Signal.Fingerprint != "fp-gone" || !forwarded.MatchedAt.Equal(now) {
		t.Fatalf("forwarded = %+v", forwarded)
	}
	fakes.publishError = errors.New("broker down")
	if _, err := newService(fakes).Enrich(context.Background(), record); !errors.Is(err, fakes.publishError) {
		t.Fatalf("error = %v", err)
	}
}
