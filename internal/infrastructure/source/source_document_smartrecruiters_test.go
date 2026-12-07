package source

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const smartRecruitersPageFixture = `{"offset":0,"limit":100,"content":[{"id":"744000012345","name":"Backend Developer (Golang)",
"company":{"name":"Eta Group"},"location":{"city":"Madrid","country":"es","remote":true},"releasedDate":"2026-03-08T07:15:00.000Z"}]}`

func TestSmartRecruitersFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatSmartRecruiters, "etagroup", smartRecruitersPageFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{{
		ExternalID: "smartrecruiters:etagroup:744000012345", URL: "https://jobs.smartrecruiters.com/etagroup/744000012345",
		Text:        "Eta Group\nBackend Developer (Golang)\nRemote, Madrid, es",
		PublishedAt: time.Date(2026, 3, 8, 7, 15, 0, 0, time.UTC),
		Attributes: map[string]string{
			signal.AttributeOrganization: "Eta Group", signal.AttributeTitle: "Backend Developer (Golang)", signal.AttributeLocation: "Remote, Madrid, es",
		},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}

func TestSmartRecruitersFormat_ParseItems_WrongShape(t *testing.T) {
	if _, err := parseWithFormat(t, target.FormatSmartRecruiters, "etagroup", `{"offset":0}`); !errors.Is(err, errUnexpectedDocumentShape) {
		t.Fatalf("error = %v, want %v", err, errUnexpectedDocumentShape)
	}
	if _, err := parseWithFormat(t, target.FormatSmartRecruiters, "etagroup", `{`); err == nil {
		t.Fatal("broken JSON accepted")
	}
}
