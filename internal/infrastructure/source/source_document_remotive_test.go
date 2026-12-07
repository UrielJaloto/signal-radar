package source

import (
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const remotiveBoardFixture = `{"jobs":[{"id":555,"url":"https://remotive.com/remote-jobs/software-dev/go-555","title":"Go Backend Developer",
"company_name":"Epsilon","candidate_required_location":"Americas","description":"<p>APIs in Go</p>","publication_date":"2026-03-13T10:00:00"},
{"id":556,"url":"https://remotive.com/remote-jobs/customer-service/support-556","title":"Support Agent","company_name":"Zeta"}]}`

func TestRemotiveFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatRemotive, "software-dev", remotiveBoardFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{{
		ExternalID: "remotive:software-dev:555", URL: "https://remotive.com/remote-jobs/software-dev/go-555",
		Text:        "Epsilon\nGo Backend Developer\nAmericas\n\nAPIs in Go",
		PublishedAt: time.Date(2026, 3, 13, 10, 0, 0, 0, time.UTC),
		Attributes:  map[string]string{signal.AttributeOrganization: "Epsilon", signal.AttributeTitle: "Go Backend Developer", signal.AttributeLocation: "Americas"},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}
