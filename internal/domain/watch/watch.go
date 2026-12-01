package watch

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	MaximumWatchesPerTenant = 50

	maximumWatchNameLength = 80
	maximumLanguages       = 10
	languageLength         = 2
)

var (
	ErrIncompleteWatch  = errors.New("incomplete watch")
	ErrInvalidWatchName = errors.New("invalid watch name")
	ErrInvalidSource    = errors.New("invalid watch source")
	ErrInvalidLanguage  = errors.New("invalid watch language")
	ErrDuplicateName    = errors.New("duplicate watch name")
)

var knownSources = []string{"bluesky", "hackernews", "github", "feed"}

type Watch struct {
	id        string
	tenantID  string
	name      string
	query     Query
	sources   []string
	languages []string
	isEnabled bool
	createdAt time.Time
	updatedAt time.Time
}

type WatchInput struct {
	ID        string
	TenantID  string
	Name      string
	QueryText string
	Sources   []string
	Languages []string
	IsEnabled bool
	CreatedAt time.Time
}

type WatchSnapshot struct {
	WatchInput
	UpdatedAt time.Time
}

func NewWatch(input WatchInput) (Watch, error) {
	if input.Sources == nil {
		input.Sources = slices.Clone(knownSources)
	}
	return RestoreWatch(WatchSnapshot{WatchInput: input, UpdatedAt: input.CreatedAt})
}

func RestoreWatch(snapshot WatchSnapshot) (Watch, error) {
	if snapshot.ID == "" || snapshot.TenantID == "" {
		return Watch{}, ErrIncompleteWatch
	}
	watch := Watch{id: snapshot.ID, tenantID: snapshot.TenantID, isEnabled: snapshot.IsEnabled, createdAt: snapshot.CreatedAt}
	if err := watch.applyChanges(snapshot.WatchInput, snapshot.UpdatedAt); err != nil {
		return Watch{}, err
	}
	return watch, nil
}

func (w *Watch) applyChanges(input WatchInput, at time.Time) error {
	steps := []func() error{
		func() error { return w.Rename(input.Name, at) },
		func() error { return w.ChangeQuery(input.QueryText, at) },
		func() error { return w.ChangeSources(input.Sources, at) },
		func() error { return w.ChangeLanguages(input.Languages, at) },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

func (w *Watch) Rename(name string, at time.Time) error {
	trimmedName := strings.TrimSpace(name)
	length := utf8.RuneCountInString(trimmedName)
	if length < 1 || length > maximumWatchNameLength {
		return ErrInvalidWatchName
	}
	w.name = trimmedName
	w.updatedAt = at
	return nil
}

func (w *Watch) ChangeQuery(text string, at time.Time) error {
	query, err := ParseQuery(text)
	if err != nil {
		return fmt.Errorf("changing watch query: %w", err)
	}
	w.query = query
	w.updatedAt = at
	return nil
}

func (w *Watch) ChangeSources(sources []string, at time.Time) error {
	if len(sources) == 0 || !containsOnly(sources, knownSources) {
		return ErrInvalidSource
	}
	w.sources = sortUnique(sources)
	w.updatedAt = at
	return nil
}

func (w *Watch) ChangeLanguages(languages []string, at time.Time) error {
	unique := sortUnique(languages)
	if len(unique) > maximumLanguages || !hasOnlyLanguageCodes(unique) {
		return ErrInvalidLanguage
	}
	w.languages = unique
	w.updatedAt = at
	return nil
}

func (w *Watch) Enable(at time.Time) {
	w.isEnabled = true
	w.updatedAt = at
}

func (w *Watch) Disable(at time.Time) {
	w.isEnabled = false
	w.updatedAt = at
}

func (w Watch) IsSourceWatched(source string) bool {
	return slices.Contains(w.sources, source)
}

func (w Watch) IsLanguageWatched(language string) bool {
	return len(w.languages) == 0 || slices.Contains(w.languages, language)
}

func (w Watch) ID() string {
	return w.id
}

func (w Watch) TenantID() string {
	return w.tenantID
}

func (w Watch) Name() string {
	return w.name
}

func (w Watch) Query() Query {
	return w.query
}

func (w Watch) Sources() []string {
	return slices.Clone(w.sources)
}

func (w Watch) Languages() []string {
	return slices.Clone(w.languages)
}

func (w Watch) IsEnabled() bool {
	return w.isEnabled
}

func (w Watch) CreatedAt() time.Time {
	return w.createdAt
}

func (w Watch) UpdatedAt() time.Time {
	return w.updatedAt
}

func containsOnly(values, allowed []string) bool {
	for _, value := range values {
		if !slices.Contains(allowed, value) {
			return false
		}
	}
	return true
}

func sortUnique(values []string) []string {
	sorted := append([]string{}, values...)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

func isLanguageCode(language string) bool {
	return len(language) == languageLength && isLowercaseASCII(language[0]) && isLowercaseASCII(language[1])
}

func hasOnlyLanguageCodes(languages []string) bool {
	for _, language := range languages {
		if !isLanguageCode(language) {
			return false
		}
	}
	return true
}

func isLowercaseASCII(character byte) bool {
	return character >= 'a' && character <= 'z'
}
