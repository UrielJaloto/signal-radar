package ingestion

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

type SourceItem struct {
	ExternalID   string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	PublishedAt  time.Time
	Cursor       string
	Attributes   map[string]string
}

type RawSignal struct {
	Source       string
	ExternalID   string
	Fingerprint  string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	PublishedAt  time.Time
	ReceivedAt   time.Time
	Attributes   map[string]string
}

func toRawSignal(item signal.Signal) RawSignal {
	return RawSignal{
		Source: item.Source(), ExternalID: item.ExternalID(), Fingerprint: item.Fingerprint(), URL: item.URL(),
		AuthorHandle: item.AuthorHandle(), Language: item.Language(), Text: item.Text(),
		PublishedAt: item.PublishedAt(), ReceivedAt: item.ReceivedAt(), Attributes: item.Attributes().Values(),
	}
}
