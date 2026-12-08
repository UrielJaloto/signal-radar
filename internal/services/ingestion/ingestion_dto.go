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
	IsWithdrawal bool
}

type RawSignal struct {
	Source       string
	ExternalID   string
	Fingerprint  string
	URL          string
	AuthorHandle string
	Language     string
	Text         string
	Times        SignalTimes
	Attributes   map[string]string
	Kind         string
}

type SignalTimes = struct {
	PublishedAt time.Time
	ReceivedAt  time.Time
}

func toRawSignal(item signal.Signal) RawSignal {
	return RawSignal{
		Source: item.Source(), ExternalID: item.ExternalID(), Fingerprint: item.Fingerprint(), URL: item.URL(),
		AuthorHandle: item.AuthorHandle(), Language: item.Language(), Text: item.Text(),
		Times: SignalTimes{PublishedAt: item.PublishedAt(), ReceivedAt: item.ReceivedAt()}, Attributes: item.Attributes().Values(),
		Kind: signal.KindPublished,
	}
}

func toWithdrawnRawSignal(withdrawal signal.Withdrawal, receivedAt time.Time) RawSignal {
	return RawSignal{
		Source: withdrawal.Source(), ExternalID: withdrawal.ExternalID(), Fingerprint: withdrawal.Fingerprint(),
		Times: SignalTimes{PublishedAt: withdrawal.WithdrawnAt(), ReceivedAt: receivedAt}, Kind: signal.KindWithdrawn,
	}
}
