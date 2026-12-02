package cli

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type recordedResource struct {
	name      string
	openError error
	journal   *[]string
}

func (r recordedResource) Name() string {
	return r.name
}

func (r recordedResource) Open(context.Context) error {
	*r.journal = append(*r.journal, "open "+r.name)
	return r.openError
}

func (r recordedResource) Close(context.Context) error {
	*r.journal = append(*r.journal, "close "+r.name)
	if r.name == "failing-close" {
		return errFailure
	}
	return nil
}

type journalCommand struct {
	journal *[]string
	failure error
}

func (c journalCommand) Name() string {
	return "replay"
}

func (c journalCommand) Run(context.Context, []string) error {
	*c.journal = append(*c.journal, "run")
	return c.failure
}

var errFailure = errors.New("resource failure")

func TestWithResources_OpensBeforeAndClosesInReverse(t *testing.T) {
	var journal []string
	command := WithResources(journalCommand{journal: &journal}, recordedResource{name: "kafka", journal: &journal}, recordedResource{name: "store", journal: &journal})
	if err := command.Run(t.Context(), nil); err != nil || command.Name() != "replay" {
		t.Fatalf("run = %v, name = %s", err, command.Name())
	}
	if want := []string{"open kafka", "open store", "run", "close store", "close kafka"}; !slices.Equal(journal, want) {
		t.Fatalf("journal = %v, want %v", journal, want)
	}
}

func TestWithResources_OpenFailureSkipsTheCommand(t *testing.T) {
	var journal []string
	command := WithResources(journalCommand{journal: &journal}, recordedResource{name: "kafka", journal: &journal}, recordedResource{name: "store", openError: errFailure, journal: &journal})
	if err := command.Run(t.Context(), nil); !errors.Is(err, errFailure) {
		t.Fatalf("error = %v", err)
	}
	if want := []string{"open kafka", "open store", "close kafka"}; !slices.Equal(journal, want) {
		t.Fatalf("journal = %v, want %v", journal, want)
	}
}

func TestWithResources_JoinsCommandAndCloseFailures(t *testing.T) {
	var journal []string
	commandFailure := errors.New("command failure")
	command := WithResources(journalCommand{journal: &journal, failure: commandFailure}, recordedResource{name: "failing-close", journal: &journal})
	err := command.Run(t.Context(), nil)
	if !errors.Is(err, commandFailure) || !errors.Is(err, errFailure) {
		t.Fatalf("error = %v, want both failures", err)
	}
}
