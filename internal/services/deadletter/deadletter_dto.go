package deadletter

import "time"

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
	Kind         string
}

type TenantMatch struct {
	TenantID string
	WatchIDs []string
}

type MatchedSignal struct {
	Version   int
	Signal    RawSignal
	Matches   []TenantMatch
	MatchedAt time.Time
}

type DeadLetter struct {
	Record         MatchedSignal
	Reason         string
	Attempts       int
	DeadLetteredAt time.Time
}

type DeadLetterQuery struct {
	From time.Time
	To   time.Time
}

type ReplayInput struct {
	From time.Time
	To   time.Time
}

type ReplayReport struct {
	Read      int
	Published int
}
