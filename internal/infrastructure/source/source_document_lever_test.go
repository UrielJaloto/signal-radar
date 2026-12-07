package source

import (
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const leverPostingsFixture = `[{"id":"9f1c","text":"Platform Engineer","hostedUrl":"https://jobs.lever.co/beta/9f1c",
"categories":{"location":"Worldwide","team":"Infra"},"descriptionPlain":"Run Kubernetes","createdAt":1773130200000},
{"id":"9f1d","text":"Go Developer","hostedUrl":"https://jobs.lever.co/beta/9f1d","categories":{},"descriptionPlain":"","createdAt":0}]`

func TestLeverFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatLever, "beta", leverPostingsFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{
		{
			ExternalID: "lever:beta:9f1c", URL: "https://jobs.lever.co/beta/9f1c", Text: "beta\nPlatform Engineer\nWorldwide\n\nRun Kubernetes",
			PublishedAt: time.UnixMilli(1773130200000).UTC(),
			Attributes:  map[string]string{signal.AttributeOrganization: "beta", signal.AttributeTitle: "Platform Engineer", signal.AttributeLocation: "Worldwide"},
		},
		{
			ExternalID: "lever:beta:9f1d", URL: "https://jobs.lever.co/beta/9f1d", Text: "beta\nGo Developer",
			Attributes: map[string]string{signal.AttributeOrganization: "beta", signal.AttributeTitle: "Go Developer"},
		},
	}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}
