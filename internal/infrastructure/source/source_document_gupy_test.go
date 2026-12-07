package source

import (
	"errors"
	"reflect"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const gupyPageFixture = `<!DOCTYPE html><html><head><script src="/app.js"></script><script id="config">{"props":{"pageProps":{"jobs":[]}}}</script></head><body><div id="__next"></div>
<script id="__NEXT_DATA__" type="application/json">{"props":{"pageProps":{"careerPage":{"name":"Delta Tech"},
"jobs":[{"id":77,"title":" Desenvolvedor Go ","department":"Engenharia","workplace":{"address":{"city":"São Paulo",
"state":"SP","country":"Brasil"},"workplaceType":"remote"}}]}}}</script></body></html>`

func TestGupyFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatGupy, "delta", gupyPageFixture)
	if err != nil {
		t.Fatal(err)
	}
	location := "remote, São Paulo, SP, Brasil"
	want := []ingestion.SourceItem{{
		ExternalID: "gupy:delta:77", URL: "https://delta.gupy.io/jobs/77", Text: "Delta Tech\nDesenvolvedor Go\n" + location + "\n\nEngenharia",
		Attributes: map[string]string{signal.AttributeOrganization: "Delta Tech", signal.AttributeTitle: "Desenvolvedor Go", signal.AttributeLocation: location},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}

func TestGupyFormat_ParseItems_FallsBackToReferenceForOrganization(t *testing.T) {
	page := `<script id="__NEXT_DATA__">{"props":{"pageProps":{"jobs":[{"id":5,"title":"Backend"}]}}}</script>`
	items, err := parseWithFormat(t, target.FormatGupy, "delta", page)
	if err != nil {
		t.Fatal(err)
	}
	if got := items[0].Attributes[signal.AttributeOrganization]; got != "delta" {
		t.Fatalf("organization = %q, want delta", got)
	}
}

func TestGupyFormat_ParseItems_RejectsPagesWithoutJobs(t *testing.T) {
	cases := map[string]string{
		"no page data":   `<html><script id="other">{}</script></html>`,
		"no jobs":        `<script id="__NEXT_DATA__">{"props":{"pageProps":{}}}</script>`,
		"empty data tag": `<script id="__NEXT_DATA__"></script><p>{"jobs":[]}</p>`,
	}
	for name, page := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := parseWithFormat(t, target.FormatGupy, "delta", page); !errors.Is(err, errUnexpectedDocumentShape) {
				t.Fatalf("error = %v, want %v", err, errUnexpectedDocumentShape)
			}
		})
	}
}

func TestGupyFormat_ParseItems_RejectsBrokenPageData(t *testing.T) {
	page := `<script id="__NEXT_DATA__">{"props":</script>`
	if _, err := parseWithFormat(t, target.FormatGupy, "delta", page); err == nil || errors.Is(err, errUnexpectedDocumentShape) {
		t.Fatalf("error = %v, want a JSON error", err)
	}
}
