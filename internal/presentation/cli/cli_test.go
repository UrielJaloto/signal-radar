package cli

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
)

const (
	periodStart = "2026-11-01T00:00:00Z"
	periodEnd   = "2026-11-02T00:00:00Z"
)

type fakeRunner struct {
	calls   int
	failure error
}

func (f *fakeRunner) Run(context.Context) error {
	f.calls++
	return f.failure
}

type fakeReplayer struct {
	input   deadletter.ReplayInput
	from    time.Time
	to      time.Time
	failure error
}

func (f *fakeReplayer) ReplayDeadLetters(_ context.Context, input deadletter.ReplayInput) (deadletter.ReplayReport, error) {
	f.input = input
	return deadletter.ReplayReport{Read: 3, Published: 2}, f.failure
}

func (f *fakeReplayer) Replay(_ context.Context, from, to time.Time) (archiving.ReplayReport, error) {
	f.from, f.to = from, to
	return archiving.ReplayReport{Objects: 1, Records: 4}, f.failure
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("closed pipe") }

func TestController_Run_Cases(t *testing.T) {
	runner, replayer := &fakeRunner{}, &fakeReplayer{}
	var errorsOutput, reports bytes.Buffer
	controller := NewController(&errorsOutput, NewRunCommand(runner), NewReplayDeadLettersCommand(replayer, &reports))
	ctx := context.Background()
	if code := controller.Run(ctx, nil); code != 0 || runner.calls != 1 {
		t.Fatalf("default = %d, calls %d", code, runner.calls)
	}
	if code := controller.Run(ctx, []string{"run"}); code != 0 || runner.calls != 2 {
		t.Fatalf("run = %d", code)
	}
	if code := controller.Run(ctx, []string{"replay-dlq", "--from", periodStart, "--to", periodEnd}); code != 0 || replayer.input.To.Day() != 2 || replayer.input.From.Day() != 1 {
		t.Fatalf("replay = %d, input %+v", code, replayer.input)
	}
	if code := controller.Run(ctx, []string{"unknown"}); code != 2 || !strings.Contains(errorsOutput.String(), "run, replay-dlq") {
		t.Fatalf("unknown = %d, %s", code, errorsOutput.String())
	}
	errorsOutput.Reset()
	runner.failure = errors.New("boom")
	if code := controller.Run(ctx, []string{"--verbose"}); code != 2 {
		t.Fatalf("default with flag = %d", code)
	}
	errorsOutput.Reset()
	if code := controller.Run(ctx, []string{"run"}); code != 1 || strings.Count(errorsOutput.String(), "boom") != 1 {
		t.Fatalf("failure = %d, %q", code, errorsOutput.String())
	}
}

func TestReplayDeadLettersCommand_Run_Cases(t *testing.T) {
	var reports bytes.Buffer
	command := NewReplayDeadLettersCommand(&fakeReplayer{}, &reports)
	if err := command.Run(context.Background(), []string{"--from", periodStart, "--to", periodEnd}); err != nil || reports.String() != "{\"read\":3,\"published\":2}\n" {
		t.Fatalf("valid: %v %q", err, reports.String())
	}
	cases := map[string][]string{
		"--to":   {"--from", periodStart},
		"--from": {"--from", "yesterday", "--to", periodEnd},
		"-bogus": {"-bogus"},
	}
	for name, arguments := range cases {
		var usage *UsageError
		if err := command.Run(context.Background(), arguments); !errors.As(err, &usage) || !strings.Contains(err.Error(), strings.TrimLeft(name, "-")) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	failing := NewReplayDeadLettersCommand(&fakeReplayer{failure: deadletter.ErrInvalidRange}, &reports)
	if err := failing.Run(context.Background(), []string{"--from", periodEnd, "--to", periodStart}); !errors.Is(err, deadletter.ErrInvalidRange) {
		t.Fatalf("service error = %v", err)
	}
	if err := NewReplayDeadLettersCommand(&fakeReplayer{}, failingWriter{}).Run(context.Background(), []string{"--from", periodStart, "--to", periodEnd}); err == nil {
		t.Fatal("write failure ignored")
	}
}

func TestReplayArchiveCommand_Run_ServiceError(t *testing.T) {
	var reports bytes.Buffer
	replayer := &fakeReplayer{}
	command := NewReplayArchiveCommand(replayer, &reports)
	if err := command.Run(context.Background(), []string{"--from", periodStart, "--to", periodEnd}); err != nil || !strings.Contains(reports.String(), `"corrupted_objects":[]`) || replayer.to.Day() != 2 {
		t.Fatalf("valid: %v %q", err, reports.String())
	}
	if err := command.Run(context.Background(), []string{"--to", periodEnd}); err == nil {
		t.Fatal("missing --from accepted")
	}
	replayer.failure = archiving.ErrInvalidRange
	if err := command.Run(context.Background(), []string{"--from", periodStart, "--to", periodEnd}); !errors.Is(err, archiving.ErrInvalidRange) {
		t.Fatalf("service error = %v", err)
	}
}

func TestRunCommand_Run_RejectsFlags(t *testing.T) {
	var usage *UsageError
	if err := NewRunCommand(&fakeRunner{}).Run(context.Background(), []string{"--x"}); !errors.As(err, &usage) || usage.Command != "run" {
		t.Fatalf("run --x = %v", err)
	}
}
