package schedule

import "context"

type Task struct {
	name string
	run  func(context.Context) error
}

type Closer struct {
	name  string
	close func(context.Context) error
}

func NewTask(name string, run func(context.Context) error) Task {
	return Task{name: name, run: run}
}

func (t Task) Name() string {
	return t.name
}

func (t Task) Run(ctx context.Context) error {
	return t.run(ctx)
}

func NewCloser(name string, close func(context.Context) error) Closer {
	return Closer{name: name, close: close}
}

func (c Closer) Name() string {
	return c.name
}

func (Closer) Open(context.Context) error {
	return nil
}

func (c Closer) Close(ctx context.Context) error {
	return c.close(ctx)
}
