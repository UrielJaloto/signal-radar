package main

import (
	"reflect"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/config"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/source"
)

func TestToIssueRepositories_KeepsEverySetting(t *testing.T) {
	got := toIssueRepositories([]config.IssueRepositorySetting{{Owner: "golang", Name: "go", Label: "help wanted"}})
	want := []source.IssueRepository{{Owner: "golang", Name: "go", Label: "help wanted"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("repositories = %+v, want %+v", got, want)
	}
}

func TestToMastodonTags_KeepsEverySetting(t *testing.T) {
	got := toMastodonTags([]config.MastodonTagSetting{{Instance: "mastodon.social", Tag: "golang"}})
	want := []source.MastodonTag{{Instance: "mastodon.social", Tag: "golang"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tags = %+v, want %+v", got, want)
	}
}
