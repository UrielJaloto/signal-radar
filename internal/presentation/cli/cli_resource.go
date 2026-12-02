package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

type Resource interface {
	Name() string
	Open(ctx context.Context) error
	Close(ctx context.Context) error
}

type ResourceCommand struct {
	command   Command
	resources []Resource
}

func WithResources(command Command, resources ...Resource) ResourceCommand {
	return ResourceCommand{command: command, resources: resources}
}

func (c ResourceCommand) Name() string {
	return c.command.Name()
}

func (c ResourceCommand) Run(ctx context.Context, arguments []string) (err error) {
	opened := make([]Resource, 0, len(c.resources))
	defer func() { err = errors.Join(err, closeResources(context.WithoutCancel(ctx), opened)) }()
	for _, resource := range c.resources {
		if err := resource.Open(ctx); err != nil {
			return fmt.Errorf("opening %s: %w", resource.Name(), err)
		}
		opened = append(opened, resource)
	}
	return c.command.Run(ctx, arguments)
}

func closeResources(ctx context.Context, opened []Resource) error {
	var failures []error
	for _, resource := range slices.Backward(opened) {
		if err := resource.Close(ctx); err != nil {
			failures = append(failures, fmt.Errorf("closing %s: %w", resource.Name(), err))
		}
	}
	return errors.Join(failures...)
}
