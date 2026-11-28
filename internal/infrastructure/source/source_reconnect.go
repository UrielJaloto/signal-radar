package source

import (
	"context"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

type Reconnector struct {
	backoff resilience.BackoffSettings
	clock   afterClock
}

func NewReconnector(backoff resilience.BackoffSettings, clock afterClock) Reconnector {
	return Reconnector{backoff: backoff, clock: clock}
}

func (r Reconnector) Wait(ctx context.Context, failures int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.clock.After(r.backoff.CalculateDelay(failures)):
		return nil
	}
}
