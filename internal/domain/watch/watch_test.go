package watch

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

var (
	createdAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	changedAt = createdAt.Add(time.Hour)
)

func validWatchInput() WatchInput {
	return WatchInput{
		ID: "w1", TenantID: "t1", Name: " Go jobs ", QueryText: "golang job",
		Sources: []string{"github", "bluesky", "github"}, Languages: []string{"pt", "en"},
		IsEnabled: true, CreatedAt: createdAt,
	}
}

func newValidWatch(t *testing.T) Watch {
	t.Helper()
	watch, err := NewWatch(validWatchInput())
	if err != nil {
		t.Fatal(err)
	}
	return watch
}

func TestNewWatch_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *WatchInput)
		err    error
	}{
		{name: "valid", change: func(*WatchInput) {}},
		{name: "empty id", change: func(input *WatchInput) { input.ID = "" }, err: ErrIncompleteWatch},
		{name: "empty tenant", change: func(input *WatchInput) { input.TenantID = "" }, err: ErrIncompleteWatch},
		{name: "name 81 runes", change: func(input *WatchInput) { input.Name = strings.Repeat("é", 81) }, err: ErrInvalidWatchName},
		{name: "query too short", change: func(input *WatchInput) { input.QueryText = "a" }, err: ErrInvalidQuery},
		{name: "no source", change: func(input *WatchInput) { input.Sources = []string{} }, err: ErrInvalidSource},
		{name: "unknown source", change: func(input *WatchInput) { input.Sources = []string{"reddit"} }, err: ErrInvalidSource},
		{name: "uppercase language", change: func(input *WatchInput) { input.Languages = []string{"pt", "EN"} }, err: ErrInvalidLanguage},
		{name: "11 languages", change: func(input *WatchInput) { input.Languages = elevenLanguages() }, err: ErrInvalidLanguage},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validWatchInput()
			testCase.change(&input)
			_, err := NewWatch(input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func TestNewWatch_OmittedSourcesMeanEverySource(t *testing.T) {
	input := validWatchInput()
	input.Sources = nil
	watch, err := NewWatch(input)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"bluesky", "document", "feed", "github", "hackernews", "issue", "mastodon", "thread"}; !slices.Equal(watch.Sources(), want) {
		t.Fatalf("sources = %v, want %v", watch.Sources(), want)
	}
}

func elevenLanguages() []string {
	return []string{"aa", "bb", "cc", "dd", "ee", "ff", "gg", "hh", "ii", "jj", "kk"}
}

func TestNewWatch_NormalizesFields(t *testing.T) {
	watch := newValidWatch(t)
	if watch.ID() != "w1" || watch.TenantID() != "t1" || watch.Name() != "Go jobs" || watch.Query().Text() != "golang job" {
		t.Fatalf("watch = %+v", watch)
	}
	if !slices.Equal(watch.Sources(), []string{"bluesky", "github"}) || !slices.Equal(watch.Languages(), []string{"en", "pt"}) {
		t.Fatalf("sources = %v, languages = %v", watch.Sources(), watch.Languages())
	}
	if !watch.IsEnabled() || !watch.CreatedAt().Equal(createdAt) || !watch.UpdatedAt().Equal(createdAt) {
		t.Fatalf("watch = %+v", watch)
	}
}

func TestRestoreWatch_KeepsUpdatedAt(t *testing.T) {
	watch, err := RestoreWatch(WatchSnapshot{WatchInput: validWatchInput(), UpdatedAt: changedAt})
	if err != nil {
		t.Fatal(err)
	}
	if !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("updated at = %v, want %v", watch.UpdatedAt(), changedAt)
	}
}

func TestWatch_Rename_UpdatesTimestamp(t *testing.T) {
	watch := newValidWatch(t)
	if err := watch.Rename("Rust", changedAt); err != nil || watch.Name() != "Rust" || !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("watch = %+v, error = %v", watch, err)
	}
	assertUnchanged(t, watch, watch.Rename(" ", changedAt.Add(time.Hour)), ErrInvalidWatchName)
}

func TestWatch_ChangeQuery_UpdatesTimestamp(t *testing.T) {
	watch := newValidWatch(t)
	if err := watch.ChangeQuery("rust", changedAt); err != nil || watch.Query().Text() != "rust" || !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("watch = %+v, error = %v", watch, err)
	}
	assertUnchanged(t, watch, watch.ChangeQuery("a", changedAt.Add(time.Hour)), ErrInvalidQuery)
}

func TestWatch_ChangeSources_UpdatesTimestamp(t *testing.T) {
	watch := newValidWatch(t)
	if err := watch.ChangeSources([]string{"feed"}, changedAt); err != nil || !slices.Equal(watch.Sources(), []string{"feed"}) || !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("watch = %+v, error = %v", watch, err)
	}
	assertUnchanged(t, watch, watch.ChangeSources([]string{"reddit"}, changedAt.Add(time.Hour)), ErrInvalidSource)
}

func TestWatch_ChangeLanguages_UpdatesTimestamp(t *testing.T) {
	watch := newValidWatch(t)
	if err := watch.ChangeLanguages(nil, changedAt); err != nil || len(watch.Languages()) != 0 || !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("watch = %+v, error = %v", watch, err)
	}
	assertUnchanged(t, watch, watch.ChangeLanguages([]string{"p1"}, changedAt.Add(time.Hour)), ErrInvalidLanguage)
}

func TestWatch_Enable_UpdatesTimestamp(t *testing.T) {
	input := validWatchInput()
	input.IsEnabled = false
	watch, _ := NewWatch(input)
	watch.Enable(changedAt)
	if !watch.IsEnabled() || !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("watch = %+v", watch)
	}
}

func TestWatch_Disable_UpdatesTimestamp(t *testing.T) {
	watch := newValidWatch(t)
	watch.Disable(changedAt)
	if watch.IsEnabled() || !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("watch = %+v", watch)
	}
}

func assertUnchanged(t *testing.T, watch Watch, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	if !watch.UpdatedAt().Equal(changedAt) {
		t.Fatalf("updated at = %v after an invalid change, want %v", watch.UpdatedAt(), changedAt)
	}
}

func TestWatch_AcceptsLanguage_Cases(t *testing.T) {
	anyLanguage := newValidWatch(t)
	_ = anyLanguage.ChangeLanguages([]string{}, changedAt)
	portuguese := newValidWatch(t)
	_ = portuguese.ChangeLanguages([]string{"pt"}, changedAt)
	cases := []struct {
		name     string
		watch    Watch
		language string
		want     bool
	}{
		{name: "any list, empty language", watch: anyLanguage, language: "", want: true},
		{name: "any list, pt", watch: anyLanguage, language: "pt", want: true},
		{name: "pt list, pt", watch: portuguese, language: "pt", want: true},
		{name: "pt list, en", watch: portuguese, language: "en", want: false},
		{name: "pt list, empty language", watch: portuguese, language: "", want: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testCase.watch.IsLanguageWatched(testCase.language); got != testCase.want {
				t.Fatalf("IsLanguageWatched = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestWatch_AcceptsSource_Cases(t *testing.T) {
	watch := newValidWatch(t)
	_ = watch.ChangeSources([]string{"bluesky"}, changedAt)
	if !watch.IsSourceWatched("bluesky") || watch.IsSourceWatched("github") {
		t.Fatalf("sources = %v", watch.Sources())
	}
}
