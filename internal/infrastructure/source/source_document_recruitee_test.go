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

const recruiteeBoardFixture = `{"offers":[{"id":3101,"title":"Site Reliability Engineer","company_name":"Theta BV","location":"Amsterdam",
"careers_url":"https://theta.recruitee.com/o/sre","description":"<p>On call for Go services</p>","published_at":"2026-03-07 16:00:00 UTC"}]}`

func TestRecruiteeFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatRecruitee, "theta", recruiteeBoardFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{{
		ExternalID: "recruitee:theta:3101", URL: "https://theta.recruitee.com/o/sre",
		Text:        "Theta BV\nSite Reliability Engineer\nAmsterdam\n\nOn call for Go services",
		PublishedAt: time.Date(2026, 3, 7, 16, 0, 0, 0, time.UTC),
		Attributes: map[string]string{
			signal.AttributeOrganization: "Theta BV", signal.AttributeTitle: "Site Reliability Engineer", signal.AttributeLocation: "Amsterdam",
		},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}

func TestRecruiteeFormat_ParseItems_WrongShape(t *testing.T) {
	if _, err := parseWithFormat(t, target.FormatRecruitee, "theta", `{"jobs":[]}`); !errors.Is(err, errUnexpectedDocumentShape) {
		t.Fatalf("error = %v, want %v", err, errUnexpectedDocumentShape)
	}
	if _, err := parseWithFormat(t, target.FormatRecruitee, "theta", `nope`); err == nil {
		t.Fatal("broken JSON accepted")
	}
}
