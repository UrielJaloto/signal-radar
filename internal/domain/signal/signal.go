package signal

import (
	"errors"
	"net/url"
	"slices"
	"time"
)

const (
	SourceBluesky    = "bluesky"
	SourceHackerNews = "hackernews"
	SourceGitHub     = "github"
	SourceFeed       = "feed"
	SourceDocument   = "document"
	SourceIssue      = "issue"
	SourceThread     = "thread"
	SourceMastodon   = "mastodon"
)

const (
	maximumExternalIDBytes = 512
	maximumURLBytes        = 2048
	maximumAuthorBytes     = 256
)

var (
	ErrInvalidSource      = errors.New("invalid signal source")
	ErrInvalidExternalID  = errors.New("invalid signal external id")
	ErrEmptyText          = errors.New("empty signal text")
	ErrInvalidURL         = errors.New("invalid signal url")
	ErrMissingPublishedAt = errors.New("missing signal published at")
)

var knownSources = []string{
	SourceBluesky, SourceHackerNews, SourceGitHub, SourceFeed,
	SourceDocument, SourceIssue, SourceThread, SourceMastodon,
}

var webSchemes = []string{"http", "https"}

type Signal struct {
	source       string
	externalID   string
	fingerprint  string
	url          string
	authorHandle string
	language     string
	text         string
	publishedAt  time.Time
	receivedAt   time.Time
	attributes   Attributes
}

type SignalInput struct {
	Source       string
	ExternalID   string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	PublishedAt  time.Time
	ReceivedAt   time.Time
	Attributes   map[string]string
}

func NewSignal(input SignalInput) (Signal, error) {
	text := NormalizeText(input.Text)
	if err := validateSignalInput(input, text); err != nil {
		return Signal{}, err
	}
	attributes, err := NewAttributes(input.Attributes)
	if err != nil {
		return Signal{}, err
	}
	return Signal{
		source: input.Source, externalID: input.ExternalID,
		fingerprint: CalculateFingerprint(input.Source, input.ExternalID), url: input.URL,
		authorHandle: truncateAtRuneBoundary(input.AuthorHandle, maximumAuthorBytes),
		language:     NormalizeLanguage(input.Language), text: text,
		publishedAt: input.PublishedAt, receivedAt: input.ReceivedAt, attributes: attributes,
	}, nil
}

func validateSignalInput(input SignalInput, text string) error {
	if err := ValidateSource(input.Source); err != nil {
		return err
	}
	if input.ExternalID == "" || len(input.ExternalID) > maximumExternalIDBytes {
		return ErrInvalidExternalID
	}
	if text == "" {
		return ErrEmptyText
	}
	if !isWebURL(input.URL) {
		return ErrInvalidURL
	}
	if input.PublishedAt.IsZero() {
		return ErrMissingPublishedAt
	}
	return nil
}

func KnownSources() []string {
	return slices.Clone(knownSources)
}

func ValidateSource(source string) error {
	if !slices.Contains(knownSources, source) {
		return ErrInvalidSource
	}
	return nil
}

func isWebURL(raw string) bool {
	if len(raw) > maximumURLBytes {
		return false
	}
	parsed, err := url.Parse(raw)
	return err == nil && parsed.IsAbs() && parsed.Host != "" && slices.Contains(webSchemes, parsed.Scheme)
}

func (s Signal) Source() string {
	return s.source
}

func (s Signal) ExternalID() string {
	return s.externalID
}

func (s Signal) Fingerprint() string {
	return s.fingerprint
}

func (s Signal) URL() string {
	return s.url
}

func (s Signal) AuthorHandle() string {
	return s.authorHandle
}

func (s Signal) Language() string {
	return s.language
}

func (s Signal) Text() string {
	return s.text
}

func (s Signal) PublishedAt() time.Time {
	return s.publishedAt
}

func (s Signal) ReceivedAt() time.Time {
	return s.receivedAt
}

func (s Signal) Attributes() Attributes {
	return s.attributes
}
