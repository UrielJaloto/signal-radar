package state

import (
	"context"
	"errors"
	"sync/atomic"
)

var ErrDraining = errors.New("process is draining")

type ShutdownState struct {
	isDraining atomic.Bool
}

func NewShutdownState() *ShutdownState {
	return &ShutdownState{}
}

func (s *ShutdownState) NotifyShutdown() {
	s.isDraining.Store(true)
}

func (s *ShutdownState) CheckNotDraining(context.Context) error {
	if s.isDraining.Load() {
		return ErrDraining
	}
	return nil
}
