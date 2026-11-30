package schedule

import (
	"context"
	"errors"
	"testing"
)

func TestTask_Run_CallsFunction(t *testing.T) {
	failure := errors.New("listen tcp :8080: address already in use")
	task := NewTask("http", func(context.Context) error { return failure })
	if err := task.Run(context.Background()); !errors.Is(err, failure) || task.Name() != "http" {
		t.Fatalf("Run = %v, name %q", err, task.Name())
	}
}

func TestCloser_Close_CallsFunction(t *testing.T) {
	closed := 0
	closer := NewCloser("tracing", func(context.Context) error {
		closed++
		return nil
	})
	if err := closer.Open(context.Background()); err != nil || closer.Name() != "tracing" {
		t.Fatalf("Open = %v", err)
	}
	if err := closer.Close(context.Background()); err != nil || closed != 1 {
		t.Fatalf("Close = %v, closed %d", err, closed)
	}
}
