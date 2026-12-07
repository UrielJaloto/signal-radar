package source

import (
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const greenhouseBoardFixture = `{"jobs":[{"id":4001,"title":"Backend Engineer (Go)","absolute_url":"https://boards.greenhouse.io/acme/jobs/4001",
"location":{"name":"Remote - LATAM"},"content":"&lt;p&gt;Build &lt;b&gt;Kafka&lt;/b&gt; pipelines&lt;/p&gt;","company_name":"Acme Labs",
"updated_at":"2026-03-10T09:30:00-03:00"},{"id":4002,"title":"Data Engineer","absolute_url":"https://boards.greenhouse.io/acme/jobs/4002",
"location":{"name":""},"content":"","company_name":"","updated_at":"not a date"}]}`

func TestGreenhouseFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatGreenhouse, "acme", greenhouseBoardFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{
		{
			ExternalID: "greenhouse:acme:4001", URL: "https://boards.greenhouse.io/acme/jobs/4001",
			Text:        "Acme Labs\nBackend Engineer (Go)\nRemote - LATAM\n\nBuild Kafka pipelines",
			PublishedAt: time.Date(2026, 3, 10, 12, 30, 0, 0, time.UTC),
			Attributes: map[string]string{
				signal.AttributeOrganization: "Acme Labs", signal.AttributeTitle: "Backend Engineer (Go)", signal.AttributeLocation: "Remote - LATAM",
			},
		},
		{
			ExternalID: "greenhouse:acme:4002", URL: "https://boards.greenhouse.io/acme/jobs/4002", Text: "acme\nData Engineer",
			Attributes: map[string]string{signal.AttributeOrganization: "acme", signal.AttributeTitle: "Data Engineer"},
		},
	}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}
