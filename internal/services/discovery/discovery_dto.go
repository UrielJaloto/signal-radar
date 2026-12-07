package discovery

import "errors"

var ErrUnknownTarget = errors.New("unknown target")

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

type HealthReport struct {
	Format    string
	Reference string
	Items     int
	IsFailure bool
}

type TargetFilter struct {
	State  string
	Origin string
}

type TargetInput struct {
	Format    string
	Reference string
}

type StateInput struct {
	Format    string
	Reference string
	State     string
}
