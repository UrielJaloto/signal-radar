package signal

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

var publishedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func validSignalInput() SignalInput {
	return SignalInput{
		Source: SourceBluesky, ExternalID: "did:plc:abc/3k", URL: "https://bsky.app/profile/abc/post/3k",
		AuthorHandle: "abc.bsky.social", Language: "pt-BR", Text: "  Vaga de Golang remota  ",
		PublishedAt: publishedAt, ReceivedAt: publishedAt.Add(time.Second),
	}
}

func TestNewSignal_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *SignalInput)
		err    error
	}{
		{name: "valid", change: func(*SignalInput) {}},
		{name: "unknown source", change: func(input *SignalInput) { input.Source = "reddit" }, err: ErrInvalidSource},
		{name: "empty external id", change: func(input *SignalInput) { input.ExternalID = "" }, err: ErrInvalidExternalID},
		{name: "513-byte external id", change: func(input *SignalInput) { input.ExternalID = strings.Repeat("x", 513) }, err: ErrInvalidExternalID},
		{name: "only spaces", change: func(input *SignalInput) { input.Text = "   " }, err: ErrEmptyText},
		{name: "ftp url", change: func(input *SignalInput) { input.URL = "ftp://x" }, err: ErrInvalidURL},
		{name: "relative url", change: func(input *SignalInput) { input.URL = "/post/1" }, err: ErrInvalidURL},
		{name: "2049-byte url", change: func(input *SignalInput) { input.URL = "https://x.com/" + strings.Repeat("a", 2035) }, err: ErrInvalidURL},
		{name: "unparsable url", change: func(input *SignalInput) { input.URL = "https://x.com/%zz" }, err: ErrInvalidURL},
		{name: "published zero", change: func(input *SignalInput) { input.PublishedAt = time.Time{} }, err: ErrMissingPublishedAt},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validSignalInput()
			testCase.change(&input)
			if _, err := NewSignal(input); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func TestNewSignal_NormalizesFields(t *testing.T) {
	input := validSignalInput()
	input.AuthorHandle = strings.Repeat("a", 255) + "é"
	signal, err := NewSignal(input)
	if err != nil {
		t.Fatal(err)
	}
	if signal.Source() != SourceBluesky || signal.ExternalID() != input.ExternalID || signal.URL() != input.URL {
		t.Fatalf("signal = %+v", signal)
	}
	if signal.Text() != "Vaga de Golang remota" || signal.Language() != "pt" || signal.AuthorHandle() != strings.Repeat("a", 255) {
		t.Fatalf("signal = %+v", signal)
	}
	if signal.Fingerprint() != CalculateFingerprint(SourceBluesky, input.ExternalID) {
		t.Fatalf("fingerprint = %s", signal.Fingerprint())
	}
	if !signal.PublishedAt().Equal(input.PublishedAt) || !signal.ReceivedAt().Equal(input.ReceivedAt) {
		t.Fatalf("signal = %+v", signal)
	}
}

func TestKnownSources_ListsEverySourceAndReturnsACopy(t *testing.T) {
	sources := KnownSources()
	want := []string{SourceBluesky, SourceHackerNews, SourceGitHub, SourceFeed, SourceDocument, SourceIssue, SourceThread, SourceMastodon}
	if !slices.Equal(sources, want) {
		t.Fatalf("KnownSources() = %v, want %v", sources, want)
	}
	sources[0] = "changed"
	if KnownSources()[0] != SourceBluesky {
		t.Fatal("KnownSources returned the shared slice")
	}
}

func TestNewSignal_Attributes(t *testing.T) {
	input := validSignalInput()
	input.Attributes = map[string]string{AttributeOrganization: "Acme"}
	created, err := NewSignal(input)
	if err != nil {
		t.Fatal(err)
	}
	if created.Attributes().Value(AttributeOrganization) != "Acme" {
		t.Fatalf("attributes = %v", created.Attributes().Values())
	}
	input.Attributes = map[string]string{"Bad": "x"}
	if _, err := NewSignal(input); !errors.Is(err, ErrInvalidAttributeKey) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidAttributeKey)
	}
}
