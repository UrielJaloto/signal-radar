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

const personioDocumentFixture = `<?xml version="1.0" encoding="UTF-8"?><workzag-jobs><position><id>1201</id><subcompany>Kappa GmbH</subcompany>
<office>Berlin</office><name>Senior Go Developer</name><createdAt>2026-03-05T10:00:00+01:00</createdAt><jobDescriptions>
<jobDescription><name>Tasks</name><value>&lt;p&gt;Build APIs&lt;/p&gt;</value></jobDescription>
<jobDescription><name>Profile</name><value>&lt;p&gt;Go and SQL&lt;/p&gt;</value></jobDescription></jobDescriptions></position></workzag-jobs>`

func TestPersonioFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatPersonio, "kappa", personioDocumentFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{{
		ExternalID: "personio:kappa:1201", URL: "https://kappa.jobs.personio.de/job/1201",
		Text:        "Kappa GmbH\nSenior Go Developer\nBerlin\n\nBuild APIs\nGo and SQL",
		PublishedAt: time.Date(2026, 3, 5, 9, 0, 0, 0, time.UTC),
		Attributes: map[string]string{
			signal.AttributeOrganization: "Kappa GmbH", signal.AttributeTitle: "Senior Go Developer", signal.AttributeLocation: "Berlin",
		},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}

func TestPersonioFormat_ParseItems_WrongShape(t *testing.T) {
	if _, err := parseWithFormat(t, target.FormatPersonio, "kappa", `<jobs><position/></jobs>`); !errors.Is(err, errUnexpectedDocumentShape) {
		t.Fatalf("error = %v, want %v", err, errUnexpectedDocumentShape)
	}
	if _, err := parseWithFormat(t, target.FormatPersonio, "kappa", `<workzag-jobs>`); err == nil {
		t.Fatal("broken XML accepted")
	}
}
