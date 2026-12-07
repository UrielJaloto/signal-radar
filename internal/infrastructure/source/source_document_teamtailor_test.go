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

const teamtailorFeedFixture = `<?xml version="1.0"?><rss version="2.0" xmlns:tt="https://teamtailor.com/locations"><channel><title>Iota jobs</title>
<item><title>Go Platform Engineer</title><link>https://iota.teamtailor.com/jobs/88-go-platform-engineer</link><guid>88</guid>
<description>&lt;p&gt;Own the &lt;b&gt;platform&lt;/b&gt;&lt;/p&gt;</description><pubDate>Fri, 06 Mar 2026 11:00:00 +0000</pubDate>
<location><name>Stockholm</name></location></item></channel></rss>`

func TestTeamtailorFormat_ParseItems(t *testing.T) {
	items, err := parseWithFormat(t, target.FormatTeamtailor, "iota", teamtailorFeedFixture)
	if err != nil {
		t.Fatal(err)
	}
	want := []ingestion.SourceItem{{
		ExternalID: "teamtailor:iota:88", URL: "https://iota.teamtailor.com/jobs/88-go-platform-engineer",
		Text:        "iota\nGo Platform Engineer\nStockholm\n\nOwn the platform",
		PublishedAt: time.Date(2026, 3, 6, 11, 0, 0, 0, time.UTC),
		Attributes: map[string]string{
			signal.AttributeOrganization: "iota", signal.AttributeTitle: "Go Platform Engineer", signal.AttributeLocation: "Stockholm",
		},
	}}
	if !reflect.DeepEqual(items, want) {
		t.Fatalf("items = %+v\nwant %+v", items, want)
	}
}

func TestTeamtailorFormat_ParseItems_WrongShape(t *testing.T) {
	if _, err := parseWithFormat(t, target.FormatTeamtailor, "iota", `<feed></feed>`); !errors.Is(err, errUnexpectedDocumentShape) {
		t.Fatalf("error = %v, want %v", err, errUnexpectedDocumentShape)
	}
	if _, err := parseWithFormat(t, target.FormatTeamtailor, "iota", `<rss><channel>`); err == nil {
		t.Fatal("broken XML accepted")
	}
}
