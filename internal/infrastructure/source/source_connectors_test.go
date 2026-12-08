package source

import (
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

func TestToIssueRepositories_KeepsEverySetting(t *testing.T) {
	got := toIssueRepositories([]config.IssueRepositorySetting{{Owner: "golang", Name: "go", Label: "help wanted"}})
	want := []IssueRepository{{Owner: "golang", Name: "go", Label: "help wanted"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("repositories = %+v, want %+v", got, want)
	}
}

func TestToThreadSelectors_KeepsEverySetting(t *testing.T) {
	pattern := regexp.MustCompile(`^Ask HN: Who is hiring`)
	got := toThreadSelectors([]config.ThreadSelectorSetting{{Author: "whoishiring", TitlePattern: pattern}})
	want := []ThreadSelector{{Author: "whoishiring", TitlePattern: pattern}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("selectors = %+v, want %+v", got, want)
	}
}

func TestToMastodonTags_KeepsEverySetting(t *testing.T) {
	got := toMastodonTags([]config.MastodonTagSetting{{Instance: "mastodon.social", Tag: "golang"}})
	want := []MastodonTag{{Instance: "mastodon.social", Tag: "golang"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tags = %+v, want %+v", got, want)
	}
}

func TestNewConnectorSet_ListsStreamConnectorsThenEveryDocumentFormatOnce(t *testing.T) {
	dependencies, _, _ := newDependencies(newFakeClock())
	sources := config.SourceSettings{HackerNewsPollInterval: time.Minute, GitHubPollInterval: time.Minute, FeedPollInterval: time.Minute}
	targets := config.TargetSettings{DocumentPollInterval: time.Hour, DocumentConcurrency: 1, MastodonPollInterval: time.Minute}
	set := NewConnectorSet(sources, targets, ConnectorDependencies{Polling: dependencies, Seen: &memorySeen{}, History: newMemoryHistory()})
	formats := buildDocumentFormats(DocumentSettings{}, dependencies)
	if len(set.Documents) != len(formats) || len(set.Connectors) != len(formats)+6 {
		t.Fatalf("documents = %d, connectors = %d, formats = %d", len(set.Documents), len(set.Connectors), len(formats))
	}
	for index, document := range set.Documents {
		if document.format.name != formats[index].name || set.Connectors[6+index] != ingestion.Connector(document) {
			t.Fatalf("document %d = %s, want %s in the same slot of the connectors", index, document.format.name, formats[index].name)
		}
	}
	if set.Documents[0].Source() != signal.SourceFeed {
		t.Fatalf("first document source = %s, want %s", set.Documents[0].Source(), signal.SourceFeed)
	}
}
