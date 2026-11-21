package match

import (
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

type Match struct {
	tenantID string
	watchIDs []string
	signal   signal.Signal
}

func (m Match) TenantID() string {
	return m.tenantID
}

func (m Match) WatchIDs() []string {
	return slices.Clone(m.watchIDs)
}

func (m Match) Signal() signal.Signal {
	return m.signal
}
