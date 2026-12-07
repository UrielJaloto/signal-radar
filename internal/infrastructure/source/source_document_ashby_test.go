package source

import (
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const ashbyBoardFixture = `{"jobs":[{"id":"a-1","title":"Senior Go Engineer","location":"Remote","jobUrl":"https://jobs.ashbyhq.com/gamma/a-1",
"descriptionPlain":"gRPC and Postgres","publishedAt":"2026-03-11T12:00:00.000Z"}]}`

func TestAshbyFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatAshby, "gamma", ashbyBoardFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{{
		ExternalID: "ashby:gamma:a-1", URL: "https://jobs.ashbyhq.com/gamma/a-1", Text: "gamma\nSenior Go Engineer\nRemote\n\ngRPC and Postgres",
		PublishedAt: time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC),
		Attributes:  map[string]string{signal.AttributeOrganization: "gamma", signal.AttributeTitle: "Senior Go Engineer", signal.AttributeLocation: "Remote"},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}
