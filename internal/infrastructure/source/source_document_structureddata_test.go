package source

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const careerPage = "https://careers.example.com/jobs"

func newStructuredDataParser() (structuredDataParser, *recordingDrops) {
	drops := &recordingDrops{}
	return structuredDataParser{types: []string{"JobPosting"}, clock: newFakeClock(), drops: drops}, drops
}

func wrapScripts(scripts ...string) []byte {
	page := `<html><head><title>Careers</title><script>var x = "{}";</script>`
	for _, script := range scripts {
		page += `<script type="application/ld+json">` + script + `</script>`
	}
	return []byte(page + `</head><body><a href="/jobs?page=2">next</a></body></html>`)
}

func TestStructuredDataFormat_ParseItems_Graph(t *testing.T) {
	parser, drops := newStructuredDataParser()
	body := wrapScripts(`{"@context":"https://schema.org","@graph":[
{"@type":"Organization","name":"Lambda Inc"},
{"@type":"JobPosting","identifier":{"@type":"PropertyValue","value":"JP-7"},"title":"Go Engineer","url":"https://careers.example.com/jobs/7",
"description":"&lt;p&gt;Streams&lt;/p&gt;","datePosted":"2026-01-01","validThrough":"2026-02-01T00:00:00Z",
"hiringOrganization":{"@type":"Organization","name":"Lambda Inc"},"jobLocationType":"TELECOMMUTE",
"jobLocation":[{"@type":"Place","address":{"addressLocality":"Recife","addressRegion":"PE","addressCountry":{"@type":"Country","name":"BR"}}}]}]}`)
	items, err := parser.parse(body, careerPage)
	if err != nil {
		t.Fatal(err)
	}
	location := "Remote, Recife, PE, BR"
	want := []ingestion.SourceItem{{
		ExternalID: "JP-7", URL: "https://careers.example.com/jobs/7", Text: "Lambda Inc\nGo Engineer\n" + location + "\n\nStreams",
		PublishedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Attributes:  map[string]string{signal.AttributeOrganization: "Lambda Inc", signal.AttributeTitle: "Go Engineer", signal.AttributeLocation: location},
	}}
	if !reflect.DeepEqual(items, want) || len(drops.reasons) != 0 {
		t.Fatalf("items = %+v, drops = %v", items, drops.reasons)
	}
}

func TestStructuredDataFormat_ParseItems_Expired(t *testing.T) {
	parser, _ := newStructuredDataParser()
	yesterday := `{"@type":"JobPosting","identifier":"1","title":"Old","validThrough":"2026-01-01T00:00:00Z"}`
	today := `{"@type":"JobPosting","identifier":"2","title":"Current","validThrough":"2026-01-02"}`
	items, err := parser.parse(wrapScripts(yesterday, today), careerPage)
	if err != nil || len(items) != 1 || items[0].ExternalID != "2" {
		t.Fatalf("items = %+v, error = %v", items, err)
	}
}

func TestStructuredDataFormat_ParseItems_InvalidJSON(t *testing.T) {
	parser, drops := newStructuredDataParser()
	items, err := parser.parse(wrapScripts(`{"@type":"JobPosting",`, `{"@type":"JobPosting","title":"Valid"}`), careerPage)
	if err != nil || len(items) != 1 || !slices.Equal(drops.reasons, []string{"structureddata:invalid_document"}) {
		t.Fatalf("items = %+v, drops = %v, error = %v", items, drops.reasons, err)
	}
	if items[0].ExternalID != careerPage+"#Valid" || items[0].URL != careerPage {
		t.Fatalf("item = %+v", items[0])
	}
}

func TestStructuredDataFormat_ParseItems_ArraysAndTypes(t *testing.T) {
	parser, drops := newStructuredDataParser()
	body := wrapScripts(
		`[{"@type":["JobPosting","Thing"],"identifier":42,"title":"Array posting","jobLocation":{"address":{"addressCountry":"PT"}}},
{"@type":"Event","title":"Meetup"},[{"@type":"JobPosting","identifier":"nested","title":"Nested"}]]`,
		`[{"@type":"JobPosting",}]`,
		`{"@type":7,"title":"Typeless"}`,
	)
	items, err := parser.parse(body, careerPage)
	if err != nil {
		t.Fatal(err)
	}
	identifiers := []string{}
	for _, item := range items {
		identifiers = append(identifiers, item.ExternalID)
	}
	if !slices.Equal(identifiers, []string{"42", "nested"}) || items[0].Attributes[signal.AttributeLocation] != "PT" {
		t.Fatalf("items = %+v", items)
	}
	if !slices.Equal(drops.reasons, []string{"structureddata:invalid_document"}) {
		t.Fatalf("drops = %v", drops.reasons)
	}
}

func TestStructuredDataFormat_ParseItems_UnreadableFieldsFallBack(t *testing.T) {
	parser, _ := newStructuredDataParser()
	body := wrapScripts(`{"@type":"JobPosting","identifier":{"name":"by-name"},"title":"T","jobLocation":"Remote somewhere"}`,
		`{"@type":"JobPosting","identifier":true,"title":"U","jobLocationType":"telecommute","jobLocation":[]}`)
	items, err := parser.parse(body, careerPage)
	if err != nil || len(items) != 2 {
		t.Fatalf("items = %+v, error = %v", items, err)
	}
	if items[0].ExternalID != "by-name" || items[0].Attributes[signal.AttributeLocation] != "" {
		t.Fatalf("first = %+v", items[0])
	}
	if items[1].ExternalID != careerPage+"#U" || items[1].Attributes[signal.AttributeLocation] != "Remote" {
		t.Fatalf("second = %+v", items[1])
	}
}

func TestStructuredDataFormat_ParseItems_DropsArrayWithUnreadableElement(t *testing.T) {
	parser, drops := newStructuredDataParser()
	items, err := parser.parse(wrapScripts(`[{"@type":"JobPosting","title":"Kept out"},"not a node"]`), careerPage)
	if err != nil || len(items) != 0 || !slices.Equal(drops.reasons, []string{"structureddata:invalid_document"}) {
		t.Fatalf("items = %+v, drops = %v, error = %v", items, drops.reasons, err)
	}
}
