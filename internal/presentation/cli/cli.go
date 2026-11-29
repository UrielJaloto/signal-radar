package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/archiving"
	"github.com/UrielJaloto/signal-radar/internal/services/deadletter"
)

const (
	exitSuccess = 0
	exitFailure = 1
	exitUsage   = 2
)

type Command interface {
	Name() string
	Run(ctx context.Context, arguments []string) error
}

type UsageError struct {
	Command string
	Detail  string
}

func (e *UsageError) Error() string {
	return fmt.Sprintf("usage of %s: %s", e.Command, e.Detail)
}

type Controller struct {
	errorOutput    io.Writer
	defaultCommand Command
	commands       []Command
}

type Runner interface {
	Run(ctx context.Context) error
}

type DeadLetterReplayer interface {
	ReplayDeadLetters(ctx context.Context, input deadletter.ReplayInput) (deadletter.ReplayReport, error)
}

type ArchiveReplayer interface {
	Replay(ctx context.Context, from, to time.Time) (archiving.ReplayReport, error)
}

type RunCommand struct {
	runner Runner
}

type ReplayDeadLettersCommand struct {
	replayer DeadLetterReplayer
	output   io.Writer
}

type ReplayArchiveCommand struct {
	replayer ArchiveReplayer
	output   io.Writer
}

type replayPeriod struct {
	from time.Time
	to   time.Time
}

type deadLetterReport struct {
	Read      int `json:"read"`
	Published int `json:"published"`
}

type archiveReport struct {
	Objects          int      `json:"objects"`
	Records          int      `json:"records"`
	Skipped          int      `json:"skipped"`
	CorruptedObjects []string `json:"corrupted_objects"`
}

func NewController(errorOutput io.Writer, defaultCommand Command, commands ...Command) Controller {
	return Controller{errorOutput: errorOutput, defaultCommand: defaultCommand, commands: append([]Command{defaultCommand}, commands...)}
}

func (c Controller) Run(ctx context.Context, arguments []string) int {
	err := c.dispatch(ctx, arguments)
	if err == nil {
		return exitSuccess
	}
	fmt.Fprintln(c.errorOutput, err)
	var usage *UsageError
	if errors.As(err, &usage) {
		return exitUsage
	}
	return exitFailure
}

func (c Controller) dispatch(ctx context.Context, arguments []string) error {
	if len(arguments) == 0 || strings.HasPrefix(arguments[0], "-") {
		return c.defaultCommand.Run(ctx, arguments)
	}
	for _, command := range c.commands {
		if command.Name() == arguments[0] {
			return command.Run(ctx, arguments[1:])
		}
	}
	return &UsageError{Command: arguments[0], Detail: "unknown command, use one of " + c.listNames()}
}

func (c Controller) listNames() string {
	names := make([]string, 0, len(c.commands))
	for _, command := range c.commands {
		names = append(names, command.Name())
	}
	return strings.Join(names, ", ")
}

func NewRunCommand(runner Runner) RunCommand {
	return RunCommand{runner: runner}
}

func (RunCommand) Name() string {
	return "run"
}

func (c RunCommand) Run(ctx context.Context, arguments []string) error {
	if len(arguments) > 0 {
		return &UsageError{Command: c.Name(), Detail: "accepts no argument, got " + strings.Join(arguments, " ")}
	}
	return c.runner.Run(ctx)
}

func NewReplayDeadLettersCommand(replayer DeadLetterReplayer, output io.Writer) ReplayDeadLettersCommand {
	return ReplayDeadLettersCommand{replayer: replayer, output: output}
}

func (ReplayDeadLettersCommand) Name() string {
	return "replay-dlq"
}

func (c ReplayDeadLettersCommand) Run(ctx context.Context, arguments []string) error {
	period, err := parsePeriod(c.Name(), arguments)
	if err != nil {
		return err
	}
	report, err := c.replayer.ReplayDeadLetters(ctx, deadletter.ReplayInput{From: period.from, To: period.to})
	if err != nil {
		return fmt.Errorf("replaying dead letters: %w", err)
	}
	return printReport(c.output, deadLetterReport{Read: report.Read, Published: report.Published})
}

func NewReplayArchiveCommand(replayer ArchiveReplayer, output io.Writer) ReplayArchiveCommand {
	return ReplayArchiveCommand{replayer: replayer, output: output}
}

func (ReplayArchiveCommand) Name() string {
	return "replay"
}

func (c ReplayArchiveCommand) Run(ctx context.Context, arguments []string) error {
	period, err := parsePeriod(c.Name(), arguments)
	if err != nil {
		return err
	}
	report, err := c.replayer.Replay(ctx, period.from, period.to)
	if err != nil {
		return fmt.Errorf("replaying archive: %w", err)
	}
	return printReport(c.output, archiveReport{
		Objects: report.Objects, Records: report.Records, Skipped: report.Skipped, CorruptedObjects: append([]string{}, report.CorruptedObjects...),
	})
}

func parsePeriod(command string, arguments []string) (replayPeriod, error) {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	from := flags.String("from", "", "start of the period, RFC 3339")
	to := flags.String("to", "", "end of the period, RFC 3339")
	if err := flags.Parse(arguments); err != nil {
		return replayPeriod{}, &UsageError{Command: command, Detail: err.Error()}
	}
	var period replayPeriod
	var err error
	if period.from, err = parseInstant(command, "--from", *from); err != nil {
		return replayPeriod{}, err
	}
	if period.to, err = parseInstant(command, "--to", *to); err != nil {
		return replayPeriod{}, err
	}
	return period, nil
}

func parseInstant(command, name, value string) (time.Time, error) {
	instant, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, &UsageError{Command: command, Detail: name + " needs an RFC 3339 time, got " + fmt.Sprintf("%q", value)}
	}
	return instant, nil
}

func printReport(output io.Writer, report any) error {
	if err := json.NewEncoder(output).Encode(report); err != nil {
		return fmt.Errorf("printing report: %w", err)
	}
	return nil
}
