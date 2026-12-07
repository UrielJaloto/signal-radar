package enrichment

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const (
	supportedVersion = 1
	singleAttempt    = 1
)

type Outcome string

const (
	OutcomeEnriched     Outcome = "enriched"
	OutcomeCached       Outcome = "cached"
	OutcomeDeadLettered Outcome = "dead_lettered"
	OutcomeWithdrawn    Outcome = "withdrawn"
)

var (
	ErrClassificationInProgress = errors.New("classification in progress elsewhere")
	ErrClassifierUnavailable    = errors.New("classifier unavailable")
	ErrLeaseLost                = errors.New("classification lease lost")
)

type ClassificationFailure struct {
	Attempts int
	Cause    error
}

func (f *ClassificationFailure) Error() string {
	return fmt.Sprintf("classification failed after %d attempts: %v", f.Attempts, f.Cause)
}

func (f *ClassificationFailure) Unwrap() error {
	return f.Cause
}

type ClassificationCache interface {
	ClaimClassification(ctx context.Context, contentKey string, lease time.Duration) (Claim, error)
	StoreClassification(ctx context.Context, contentKey, leaseToken string, result ClassificationResponse) error
	ReleaseClaim(ctx context.Context, contentKey, leaseToken string) error
}

type Classifier interface {
	Classify(ctx context.Context, request ClassificationRequest) (ClassificationResponse, error)
}

type EnrichedPublisher interface {
	PublishEnriched(ctx context.Context, enriched []EnrichedSignal) error
}

type DeadLetterPublisher interface {
	PublishDeadLetter(ctx context.Context, letter DeadLetter) error
}

type Clock interface {
	Now() time.Time
}

type Dependencies struct {
	Cache       ClassificationCache
	Classifier  Classifier
	Publisher   EnrichedPublisher
	DeadLetters DeadLetterPublisher
	Clock       Clock
}

type EnrichmentSettings struct {
	Lease time.Duration
}

type Service struct {
	dependencies Dependencies
	settings     EnrichmentSettings
}

type contentClaim struct {
	key        string
	leaseToken string
}

func NewService(dependencies Dependencies, settings EnrichmentSettings) *Service {
	return &Service{dependencies: dependencies, settings: settings}
}

func (s *Service) Enrich(ctx context.Context, record MatchedSignal) (Outcome, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if record.Version != supportedVersion {
		return s.publishDeadLetter(ctx, record, "unsupported version "+strconv.Itoa(record.Version), singleAttempt)
	}
	if record.Signal.Kind == signal.KindWithdrawn {
		return OutcomeWithdrawn, s.publishWithdrawal(ctx, record)
	}
	key := buildContentKey(record.Signal.Language, record.Signal.Text)
	claim, err := s.dependencies.Cache.ClaimClassification(ctx, key, s.settings.Lease)
	if err != nil {
		return "", fmt.Errorf("claiming classification: %w", err)
	}
	if claim.IsCached {
		return OutcomeCached, s.publishEnriched(ctx, record, claim.Classification)
	}
	return s.enrichNewContent(ctx, record, contentClaim{key: key, leaseToken: claim.LeaseToken})
}

func (s *Service) enrichNewContent(ctx context.Context, record MatchedSignal, claim contentClaim) (Outcome, error) {
	result, err := s.classify(ctx, record.Signal)
	if err != nil {
		return s.handleClassificationError(ctx, record, claim, err)
	}
	if err := s.dependencies.Cache.StoreClassification(ctx, claim.key, claim.leaseToken, result); err != nil {
		return "", fmt.Errorf("storing classification: %w", err)
	}
	return OutcomeEnriched, s.publishEnriched(ctx, record, result)
}

func (s *Service) classify(ctx context.Context, raw RawSignal) (ClassificationResponse, error) {
	response, err := s.dependencies.Classifier.Classify(ctx, ClassificationRequest{Language: raw.Language, Text: raw.Text})
	if err != nil {
		return ClassificationResponse{}, err
	}
	classification, err := signal.NewClassification(signal.ClassificationInput{
		Topics: response.Topics, Sentiment: response.Sentiment, IsJobPosting: response.IsJobPosting,
		Summary: response.Summary, Language: response.Language,
	})
	if err != nil {
		return ClassificationResponse{}, err
	}
	return toClassificationResponse(classification, response.Classifier, s.dependencies.Clock.Now()), nil
}

func (s *Service) handleClassificationError(ctx context.Context, record MatchedSignal, claim contentClaim, cause error) (Outcome, error) {
	if err := s.dependencies.Cache.ReleaseClaim(ctx, claim.key, claim.leaseToken); err != nil {
		return "", errors.Join(cause, fmt.Errorf("releasing classification claim: %w", err))
	}
	if errors.Is(cause, ErrClassifierUnavailable) {
		return "", cause
	}
	var failure *ClassificationFailure
	if errors.As(cause, &failure) {
		return s.publishDeadLetter(ctx, record, failure.Error(), failure.Attempts)
	}
	if errors.Is(cause, signal.ErrInvalidClassification) {
		return s.publishDeadLetter(ctx, record, cause.Error(), singleAttempt)
	}
	return "", fmt.Errorf("classifying signal: %w", cause)
}

func (s *Service) publishDeadLetter(ctx context.Context, record MatchedSignal, reason string, attempts int) (Outcome, error) {
	if err := s.dependencies.DeadLetters.PublishDeadLetter(ctx, DeadLetter{Record: record, Reason: reason, Attempts: attempts}); err != nil {
		return "", fmt.Errorf("publishing dead letter: %w", err)
	}
	return OutcomeDeadLettered, nil
}

func (s *Service) publishEnriched(ctx context.Context, record MatchedSignal, result ClassificationResponse) error {
	if err := s.dependencies.Publisher.PublishEnriched(ctx, toEnrichedSignals(record, result)); err != nil {
		return fmt.Errorf("publishing enriched signals: %w", err)
	}
	return nil
}

func (s *Service) publishWithdrawal(ctx context.Context, record MatchedSignal) error {
	withdrawal := EnrichedSignal{Signal: record.Signal, MatchedAt: record.MatchedAt}
	if err := s.dependencies.Publisher.PublishEnriched(ctx, []EnrichedSignal{withdrawal}); err != nil {
		return fmt.Errorf("publishing withdrawal: %w", err)
	}
	return nil
}

func buildContentKey(language, text string) string {
	sum := sha256.Sum256([]byte(language + "\n" + text))
	return hex.EncodeToString(sum[:])
}
