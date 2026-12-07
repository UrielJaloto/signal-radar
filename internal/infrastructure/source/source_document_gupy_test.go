package source

import (
	"reflect"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const gupyBoardFixture = `{"data":[{"id":77,"name":"Desenvolvedor Go","careerPageName":"Delta Tech","jobUrl":"https://delta.gupy.io/jobs/77",
"city":"São Paulo","state":"SP","country":"Brasil","workplaceType":"remote","description":"<p>Microsserviços</p>",
"publishedDate":"2026-03-12T08:00:00.000Z"}]}`

func TestGupyFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatGupy, "delta", gupyBoardFixture)
	if err != nil {
		t.Fatal(err)
	}
	location := "remote, São Paulo, SP, Brasil"
	want := []ingestion.SourceItem{{
		ExternalID: "gupy:delta:77", URL: "https://delta.gupy.io/jobs/77", Text: "Delta Tech\nDesenvolvedor Go\n" + location + "\n\nMicrosserviços",
		PublishedAt: time.Date(2026, 3, 12, 8, 0, 0, 0, time.UTC),
		Attributes:  map[string]string{signal.AttributeOrganization: "Delta Tech", signal.AttributeTitle: "Desenvolvedor Go", signal.AttributeLocation: location},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}
