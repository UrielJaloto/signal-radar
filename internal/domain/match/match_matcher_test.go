package match

import (
	"slices"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var createdAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type watchSpecification struct {
	id        string
	tenantID  string
	query     string
	sources   []string
	languages []string
	isEnabled bool
}

func buildWatch(t testing.TB, specification watchSpecification) watch.Watch {
	t.Helper()
	sources := specification.sources
	if len(sources) == 0 {
		sources = []string{signal.SourceBluesky, signal.SourceGitHub}
	}
	built, err := watch.NewWatch(watch.WatchInput{
		ID: specification.id, TenantID: specification.tenantID, Name: specification.id, QueryText: specification.query,
		Sources: sources, Languages: specification.languages, IsEnabled: specification.isEnabled, CreatedAt: createdAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	return built
}

func enabledWatch(t testing.TB, id, tenantID, query string) watch.Watch {
	t.Helper()
	return buildWatch(t, watchSpecification{id: id, tenantID: tenantID, query: query, isEnabled: true})
}

func buildSignal(t testing.TB, source, language, text string) signal.Signal {
	t.Helper()
	built, err := signal.NewSignal(signal.SignalInput{
		Source: source, ExternalID: "e1", URL: "https://example.com/1", Language: language,
		Text: text, PublishedAt: createdAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	return built
}

func matchedWatchIDs(matches []Match) []string {
	watchIDs := []string{}
	for _, found := range matches {
		watchIDs = append(watchIDs, found.WatchIDs()...)
	}
	return watchIDs
}

func assertTextMatches(t *testing.T, query string, texts []string, want []bool) {
	t.Helper()
	matcher := NewMatcher([]watch.Watch{enabledWatch(t, "w1", "t1", query)})
	for index, text := range texts {
		matches := matcher.Match(buildSignal(t, signal.SourceBluesky, "", text))
		if got := len(matches) == 1; got != want[index] {
			t.Errorf("query %q on %q matched = %v, want %v", query, text, got, want[index])
		}
	}
}

func TestMatcher_Match_WordBoundaries(t *testing.T) {
	assertTextMatches(t, "go", []string{"Go, rocks", "go!", "good", "golang"}, []bool{true, true, false, false})
}

func TestMatcher_Match_Accents(t *testing.T) {
	assertTextMatches(t, "programacao", []string{"Programação em Go"}, []bool{true})
}

func TestMatcher_Match_Operators(t *testing.T) {
	assertTextMatches(t, "golang (job OR hiring) -senior",
		[]string{"golang job", "golang hiring now", "golang senior job", "job"}, []bool{true, true, false, false})
}

func TestMatcher_Match_Phrase(t *testing.T) {
	assertTextMatches(t, `"remote go"`, []string{"remote go role", "go remote"}, []bool{true, false})
}

func TestMatcher_Match_NestedNegation(t *testing.T) {
	assertTextMatches(t, "golang -(remote -brazil)",
		[]string{"golang", "golang remote", "golang remote brazil"}, []bool{true, false, true})
}

func TestMatcher_Match_SourceAndLanguage(t *testing.T) {
	filtered := buildWatch(t, watchSpecification{
		id: "w1", tenantID: "t1", query: "golang", sources: []string{signal.SourceGitHub}, languages: []string{"pt"}, isEnabled: true,
	})
	matcher := NewMatcher([]watch.Watch{filtered})
	cases := []struct {
		source   string
		language string
		want     bool
	}{
		{source: signal.SourceBluesky, language: "pt", want: false},
		{source: signal.SourceGitHub, language: "en", want: false},
		{source: signal.SourceGitHub, language: "pt", want: true},
		{source: signal.SourceGitHub, language: "", want: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.source+" "+testCase.language, func(t *testing.T) {
			matches := matcher.Match(buildSignal(t, testCase.source, testCase.language, "golang"))
			if got := len(matches) == 1; got != testCase.want {
				t.Fatalf("matched = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestMatcher_Match_GroupsByTenant(t *testing.T) {
	matcher := NewMatcher([]watch.Watch{
		enabledWatch(t, "w3", "tb", "golang"),
		enabledWatch(t, "w2", "ta", "golang"),
		enabledWatch(t, "w1", "ta", "golang job"),
	})
	item := buildSignal(t, signal.SourceBluesky, "", "golang job")
	matches := matcher.Match(item)
	if len(matches) != 2 || matches[0].TenantID() != "ta" || matches[1].TenantID() != "tb" {
		t.Fatalf("matches = %+v", matches)
	}
	if !slices.Equal(matches[0].WatchIDs(), []string{"w1", "w2"}) || !slices.Equal(matches[1].WatchIDs(), []string{"w3"}) {
		t.Fatalf("watch ids = %v, %v", matches[0].WatchIDs(), matches[1].WatchIDs())
	}
	if matches[0].Signal().Fingerprint() != item.Fingerprint() {
		t.Fatal("match does not carry the signal")
	}
}

func TestMatcher_Match_DisabledWatch(t *testing.T) {
	disabled := buildWatch(t, watchSpecification{id: "w1", tenantID: "t1", query: "golang"})
	matcher := NewMatcher([]watch.Watch{disabled})
	if matcher.WatchCount() != 0 || len(matcher.Match(buildSignal(t, signal.SourceBluesky, "", "golang"))) != 0 {
		t.Fatal("disabled watch matched")
	}
}

func TestMatcher_Match_SpecialTokens(t *testing.T) {
	matcher := NewMatcher([]watch.Watch{
		enabledWatch(t, "cpp", "t1", "c++"),
		enabledWatch(t, "csharp", "t1", "c#"),
		enabledWatch(t, "go", "t1", "golang"),
	})
	cases := []struct {
		text string
		want []string
	}{
		{text: "I like C++", want: []string{"cpp"}},
		{text: "c# dev", want: []string{"csharp"}},
		{text: "#golang rocks", want: []string{"go"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.text, func(t *testing.T) {
			got := matchedWatchIDs(matcher.Match(buildSignal(t, signal.SourceBluesky, "", testCase.text)))
			if !slices.Equal(got, testCase.want) {
				t.Fatalf("watch ids = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestWordSequence_CanSatisfy_UnknownExpression(t *testing.T) {
	if (wordSequence{words: []string{"golang"}}).canSatisfy(compiledExpression{}) {
		t.Fatal("nil expression satisfied")
	}
}
