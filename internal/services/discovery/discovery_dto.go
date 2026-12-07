package discovery

type Mention struct {
	Text         string
	URL          string
	Organization string
}

type ProbeOutcome int

const (
	ProbeValid ProbeOutcome = iota
	ProbeInvalid
)
