//go:build integration

package clock

import (
	"testing"
	"time"
)

func TestClock_Now_IsUTC(t *testing.T) {
	if location := NewClock().Now().Location(); location != time.UTC {
		t.Fatalf("location = %v, want UTC", location)
	}
}

func TestClock_After_Fires(t *testing.T) {
	select {
	case <-NewClock().After(time.Millisecond):
	case <-time.After(time.Second):
		t.Fatal("After did not fire within 1s")
	}
}

func TestClock_NewTicker_StopsTicking(t *testing.T) {
	ticks, stop := NewClock().NewTicker(time.Millisecond)
	<-ticks
	<-ticks
	stop()
	select {
	case <-ticks:
	default:
	}
	select {
	case <-ticks:
		t.Fatal("ticker ticked after stop")
	case <-time.After(50 * time.Millisecond):
	}
}
