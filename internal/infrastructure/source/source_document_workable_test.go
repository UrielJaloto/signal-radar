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

const workableAccountFixture = `{"name":"Zeta Systems","jobs":[{"title":"Go Engineer","shortcode":"AB12","url":"https://apply.workable.com/zeta/j/AB12/",
"city":"Lisbon","state":"","country":"Portugal","telecommuting":true,"description":"<p>Event sourcing</p>","published_on":"2026-03-09"},
{"title":"Office Manager","shortcode":"AB13","url":"https://apply.workable.com/zeta/j/AB13/","city":"","country":"","telecommuting":false,"description":"","published_on":""}]}`

func TestWorkableFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatWorkable, "zeta", workableAccountFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{
		{
			ExternalID: "workable:zeta:AB12", URL: "https://apply.workable.com/zeta/j/AB12/",
			Text:        "Zeta Systems\nGo Engineer\nRemote, Lisbon, Portugal\n\nEvent sourcing",
			PublishedAt: time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC),
			Attributes: map[string]string{
				signal.AttributeOrganization: "Zeta Systems", signal.AttributeTitle: "Go Engineer", signal.AttributeLocation: "Remote, Lisbon, Portugal",
			},
		},
		{
			ExternalID: "workable:zeta:AB13", URL: "https://apply.workable.com/zeta/j/AB13/", Text: "Zeta Systems\nOffice Manager",
			Attributes: map[string]string{signal.AttributeOrganization: "Zeta Systems", signal.AttributeTitle: "Office Manager"},
		},
	}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}

func TestWorkableFormat_ParseItems_WrongShape(t *testing.T) {
	if _, err := parseWithFormat(t, target.FormatWorkable, "zeta", `{"name":"Zeta","results":[]}`); !errors.Is(err, errUnexpectedDocumentShape) {
		t.Fatalf("error = %v, want %v", err, errUnexpectedDocumentShape)
	}
	if _, err := parseWithFormat(t, target.FormatWorkable, "zeta", `[`); err == nil {
		t.Fatal("broken JSON accepted")
	}
}
