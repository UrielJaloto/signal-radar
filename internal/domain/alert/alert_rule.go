package alert

import (
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const (
	MaximumRulesPerTenant = 20

	secretLength       = 43
	minimumTopicLength = 2
	maximumTopicLength = 40
	base64URLAlphabet  = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)

var (
	ErrInvalidKind   = errors.New("invalid alert kind")
	ErrInvalidRule   = errors.New("invalid alert rule")
	ErrInvalidFilter = errors.New("invalid alert filter")
)

var knownSentiments = []string{signal.SentimentPositive, signal.SentimentNeutral, signal.SentimentNegative}

type Filters struct {
	IsJobPostingOnly bool
	Sentiment        string
	Topic            string
}

type Rule struct {
	id          string
	tenantID    string
	watchID     string
	kind        string
	destination Destination
	filters     Filters
	secret      string
	isEnabled   bool
	createdAt   time.Time
	updatedAt   time.Time
}

type RuleInput struct {
	ID          string
	TenantID    string
	WatchID     string
	Kind        string
	Destination string
	Filters     Filters
	Secret      string
	IsEnabled   bool
	CreatedAt   time.Time
}

type RuleSnapshot struct {
	RuleInput
	UpdatedAt time.Time
}

func NewRule(input RuleInput) (Rule, error) {
	return RestoreRule(RuleSnapshot{RuleInput: input, UpdatedAt: input.CreatedAt})
}

func RestoreRule(snapshot RuleSnapshot) (Rule, error) {
	if err := validateRuleInput(snapshot.RuleInput); err != nil {
		return Rule{}, err
	}
	destination, err := NewDestination(snapshot.Destination)
	if err != nil {
		return Rule{}, err
	}
	return Rule{
		id: snapshot.ID, tenantID: snapshot.TenantID, watchID: snapshot.WatchID, kind: snapshot.Kind,
		destination: destination, filters: snapshot.Filters.normalize(), secret: snapshot.Secret,
		isEnabled: snapshot.IsEnabled, createdAt: snapshot.CreatedAt, updatedAt: snapshot.UpdatedAt,
	}, nil
}

func validateRuleInput(input RuleInput) error {
	if !slices.Contains(knownKinds, input.Kind) {
		return ErrInvalidKind
	}
	if slices.Contains([]string{input.ID, input.TenantID, input.WatchID}, "") || !isSigningSecret(input.Secret) {
		return ErrInvalidRule
	}
	return validateFilters(input.Kind, input.Filters.normalize())
}

func validateFilters(kind string, filters Filters) error {
	if kind == KindSpike && filters != (Filters{}) {
		return ErrInvalidFilter
	}
	if filters.Sentiment != "" && !slices.Contains(knownSentiments, filters.Sentiment) {
		return ErrInvalidFilter
	}
	if filters.Topic != "" && !isTopicLengthValid(filters.Topic) {
		return ErrInvalidFilter
	}
	return nil
}

func (f Filters) normalize() Filters {
	f.Topic = strings.ToLower(strings.TrimSpace(f.Topic))
	return f
}

func isTopicLengthValid(topic string) bool {
	length := utf8.RuneCountInString(topic)
	return length >= minimumTopicLength && length <= maximumTopicLength
}

func isSigningSecret(secret string) bool {
	return len(secret) == secretLength && strings.Trim(secret, base64URLAlphabet) == ""
}

func (r *Rule) Disable(at time.Time) {
	r.isEnabled = false
	r.updatedAt = at
}

func (r *Rule) Enable(at time.Time) {
	r.isEnabled = true
	r.updatedAt = at
}

func (r *Rule) ChangeDestination(raw string, at time.Time) error {
	destination, err := NewDestination(raw)
	if err != nil {
		return err
	}
	r.destination = destination
	r.updatedAt = at
	return nil
}

func (r *Rule) ChangeFilters(filters Filters, at time.Time) error {
	normalized := filters.normalize()
	if err := validateFilters(r.kind, normalized); err != nil {
		return err
	}
	r.filters = normalized
	r.updatedAt = at
	return nil
}

func (r Rule) CanDeliver(classification signal.Classification) bool {
	if r.filters.IsJobPostingOnly && !classification.IsJobPosting() {
		return false
	}
	if r.filters.Sentiment != "" && r.filters.Sentiment != classification.Sentiment() {
		return false
	}
	return r.filters.Topic == "" || slices.Contains(classification.Topics(), r.filters.Topic)
}

func (r Rule) ID() string {
	return r.id
}

func (r Rule) TenantID() string {
	return r.tenantID
}

func (r Rule) WatchID() string {
	return r.watchID
}

func (r Rule) Kind() string {
	return r.kind
}

func (r Rule) Destination() Destination {
	return r.destination
}

func (r Rule) Filters() Filters {
	return r.filters
}

func (r Rule) Secret() string {
	return r.secret
}

func (r Rule) IsEnabled() bool {
	return r.isEnabled
}

func (r Rule) CreatedAt() time.Time {
	return r.createdAt
}

func (r Rule) UpdatedAt() time.Time {
	return r.updatedAt
}
