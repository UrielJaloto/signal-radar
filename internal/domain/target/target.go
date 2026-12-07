package target

import (
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	FormatRSS             = "rss"
	FormatAtom            = "atom"
	FormatGreenhouse      = "greenhouse"
	FormatLever           = "lever"
	FormatAshby           = "ashby"
	FormatWorkable        = "workable"
	FormatSmartRecruiters = "smartrecruiters"
	FormatRecruitee       = "recruitee"
	FormatTeamtailor      = "teamtailor"
	FormatPersonio        = "personio"
	FormatGupy            = "gupy"
	FormatRemotive        = "remotive"
	FormatStructuredData  = "structureddata"
)

const (
	StateCandidate = "candidate"
	StateActive    = "active"
	StateRejected  = "rejected"
	StatePaused    = "paused"
)

const (
	OriginConfigured = "configured"
	OriginDiscovered = "discovered"
	OriginProbed     = "probed"
)

const (
	RejectedProbeDelay         = 30 * 24 * time.Hour
	PausedProbeDelay           = 24 * time.Hour
	MaximumConsecutiveFailures = 10
	maximumReferenceBytes      = 2048
)

var (
	ErrUnknownFormat           = errors.New("unknown target format")
	ErrInvalidTarget           = errors.New("invalid target reference")
	ErrUnknownOrigin           = errors.New("unknown target origin")
	ErrInvalidTargetTransition = errors.New("invalid target transition")
)

var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

var urlFormats = []string{FormatRSS, FormatAtom, FormatStructuredData}

var slugFormats = []string{
	FormatGreenhouse, FormatLever, FormatAshby, FormatWorkable, FormatSmartRecruiters,
	FormatRecruitee, FormatTeamtailor, FormatPersonio, FormatGupy, FormatRemotive,
}

var origins = []string{OriginConfigured, OriginDiscovered, OriginProbed}

var probeDelays = map[string]time.Duration{
	StateCandidate: 0,
	StateRejected:  RejectedProbeDelay,
	StatePaused:    PausedProbeDelay,
}

type Target struct {
	format    string
	reference string
	origin    string
	state     string
	changedAt time.Time
	health    Health
}

type Snapshot struct {
	Format    string
	Reference string
	Origin    string
	State     string
	ChangedAt time.Time
	Health    Health
}

type Health struct {
	LastSuccessAt       time.Time
	LastFailureAt       time.Time
	ConsecutiveFailures int
	Items               int
}

func NewTarget(format, reference, origin string) (Target, error) {
	if err := ValidateReference(format, reference); err != nil {
		return Target{}, err
	}
	if !slices.Contains(origins, origin) {
		return Target{}, ErrUnknownOrigin
	}
	return Target{format: format, reference: reference, origin: origin, state: StateCandidate}, nil
}

func ValidateReference(format, reference string) error {
	switch {
	case slices.Contains(slugFormats, format):
		return validateSlug(reference)
	case slices.Contains(urlFormats, format):
		return validateDocumentURL(reference)
	}
	return ErrUnknownFormat
}

func validateSlug(reference string) error {
	if !slugPattern.MatchString(reference) {
		return ErrInvalidTarget
	}
	return nil
}

func validateDocumentURL(reference string) error {
	if len(reference) > maximumReferenceBytes {
		return ErrInvalidTarget
	}
	parsed, err := url.Parse(reference)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil {
		return ErrInvalidTarget
	}
	return nil
}

func IsSlugFormat(format string) bool {
	return slices.Contains(slugFormats, format)
}

func SlugFormats() []string {
	return slices.Clone(slugFormats)
}

func States() []string {
	return []string{StateCandidate, StateActive, StateRejected, StatePaused}
}

func Origins() []string {
	return slices.Clone(origins)
}

func BuildKey(format, reference string) string {
	return format + ":" + reference
}

func Formats() []string {
	return slices.Concat(urlFormats, slugFormats)
}

func (t *Target) Activate(at time.Time) error {
	if t.state == StateActive {
		return ErrInvalidTargetTransition
	}
	t.moveTo(StateActive, at)
	t.health = Health{}
	return nil
}

func (t *Target) Reject(at time.Time) error {
	if t.state != StateCandidate && t.state != StateRejected {
		return ErrInvalidTargetTransition
	}
	t.moveTo(StateRejected, at)
	return nil
}

func (t *Target) Pause(at time.Time) error {
	if t.state != StateActive && t.state != StatePaused {
		return ErrInvalidTargetTransition
	}
	t.moveTo(StatePaused, at)
	return nil
}

func (t *Target) RecordSuccess(at time.Time, items int) error {
	if t.state != StateActive {
		return ErrInvalidTargetTransition
	}
	t.health.LastSuccessAt = at
	t.health.ConsecutiveFailures = 0
	t.health.Items = items
	return nil
}

func (t *Target) RecordFailure(at time.Time) error {
	if t.state != StateActive {
		return ErrInvalidTargetTransition
	}
	t.health.LastFailureAt = at
	t.health.ConsecutiveFailures++
	if t.health.ConsecutiveFailures >= MaximumConsecutiveFailures {
		t.moveTo(StatePaused, at)
	}
	return nil
}

func (t *Target) moveTo(state string, at time.Time) {
	t.state = state
	t.changedAt = at
}

func (t Target) CanProbe(now time.Time) bool {
	delay, isProbed := probeDelays[t.state]
	return isProbed && !now.Before(t.changedAt.Add(delay))
}

func (t Target) Key() string {
	return BuildKey(t.format, t.reference)
}

func (t Target) Format() string {
	return t.format
}

func (t Target) Reference() string {
	return t.reference
}

func (t Target) Origin() string {
	return t.origin
}

func (t Target) State() string {
	return t.state
}

func (t Target) ChangedAt() time.Time {
	return t.changedAt
}

func (t Target) Health() Health {
	return t.health
}

func DeriveSlug(organization string) string {
	var builder strings.Builder
	isSeparatorPending := false
	for _, character := range strings.ToLower(organization) {
		isWordCharacter := character < utf8.RuneSelf && (unicode.IsLetter(character) || unicode.IsDigit(character))
		if !isWordCharacter {
			isSeparatorPending = builder.Len() > 0
			continue
		}
		if isSeparatorPending {
			builder.WriteByte('-')
			isSeparatorPending = false
		}
		builder.WriteRune(character)
	}
	slug := builder.String()
	if validateSlug(slug) != nil {
		return ""
	}
	return slug
}

func RestoreTarget(snapshot Snapshot) (Target, error) {
	restored, err := NewTarget(snapshot.Format, snapshot.Reference, snapshot.Origin)
	if err != nil {
		return Target{}, err
	}
	if _, isKnown := probeDelays[snapshot.State]; !isKnown && snapshot.State != StateActive {
		return Target{}, ErrInvalidTargetTransition
	}
	restored.state, restored.changedAt, restored.health = snapshot.State, snapshot.ChangedAt, snapshot.Health
	return restored, nil
}

func (t Target) Snapshot() Snapshot {
	return Snapshot{Format: t.format, Reference: t.reference, Origin: t.origin, State: t.state, ChangedAt: t.changedAt, Health: t.health}
}
