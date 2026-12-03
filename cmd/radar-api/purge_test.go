package main

import (
	"context"
	"errors"
	"testing"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/clock"
	"github.com/UrielJaloto/signal-radar/internal/services/idempotency"
)

func TestPurgeWith_StopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	purge := purgeWith(idempotency.NewService(nil, nil, clock.NewClock()))
	if err := purge(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("purge error = %v, want context.Canceled", err)
	}
}
