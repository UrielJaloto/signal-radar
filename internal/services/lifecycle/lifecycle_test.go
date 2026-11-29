package lifecycle

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type journal struct {
	mutex   sync.Mutex
	entries []string
}

func (j *journal) record(entry string) {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	j.entries = append(j.entries, entry)
}

func (j *journal) list() []string {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	return slices.Clone(j.entries)
}

type outageError struct{}

func (outageError) Error() string     { return "connection refused" }
func (outageError) Unavailable() bool { return true }

type fakeResource struct {
	name     string
	journal  *journal
	openings []error
	calls    atomic.Int32
	gate     <-chan struct{}
	close    func(ctx context.Context) error
}

func (r *fakeResource) Name() string { return r.name }

func (r *fakeResource) Open(context.Context) error {
	if r.gate != nil {
		<-r.gate
	}
	call := int(r.calls.Add(1))
	if call <= len(r.openings) {
		return r.openings[call-1]
	}
	r.journal.record("open " + r.name)
	return nil
}

func (r *fakeResource) Close(ctx context.Context) error {
	r.journal.record("close " + r.name)
	if r.close != nil {
		return r.close(ctx)
	}
	return nil
}

type fakeComponent struct {
	name string
	run  func(ctx context.Context) error
}

func (c fakeComponent) Name() string                  { return c.name }
func (c fakeComponent) Run(ctx context.Context) error { return c.run(ctx) }

func waitForCancel(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

type countingNotifier struct {
	count atomic.Int32
}

func (n *countingNotifier) NotifyShutdown() { n.count.Add(1) }

type fakeWaiter struct {
	mutex  sync.Mutex
	delays []time.Duration
}

func (w *fakeWaiter) After(delay time.Duration) <-chan time.Time {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.delays = append(w.delays, delay)
	fired := make(chan time.Time, 1)
	fired <- time.Time{}
	return fired
}

func secondsBackoff(failures int) time.Duration {
	return time.Duration(failures) * time.Second
}

func newTestService(resources []Resource, components []Component, notifiers ...ShutdownNotifier) (*Service, *fakeWaiter) {
	waiter := &fakeWaiter{}
	return NewService(RunDependencies{
		Resources: resources, Components: components, ShutdownNotifiers: notifiers,
		ShutdownTimeout: time.Second, Backoff: secondsBackoff, Clock: waiter,
	}), waiter
}

func runInBackground(service *Service) (context.CancelFunc, <-chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- service.Run(ctx) }()
	return cancel, done
}

func TestService_Run_OpensRunsCloses(t *testing.T) {
	record := &journal{}
	resources := []Resource{&fakeResource{name: "a", journal: record}, &fakeResource{name: "b", journal: record}}
	started := make(chan struct{}, 2)
	running := func(ctx context.Context) error {
		started <- struct{}{}
		return waitForCancel(ctx)
	}
	service, _ := newTestService(resources, []Component{fakeComponent{"http", running}, fakeComponent{"consumer", running}})
	cancel, done := runInBackground(service)
	<-started
	<-started
	for len(record.list()) < 2 {
		runtime.Gosched()
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	if got := record.list(); !slices.Equal(got, []string{"open a", "open b", "close b", "close a"}) {
		t.Fatalf("order = %v", got)
	}
}

func TestService_Run_OpenFailure(t *testing.T) {
	record := &journal{}
	cause := errors.New("password authentication failed")
	resources := []Resource{&fakeResource{name: "a", journal: record}, &fakeResource{name: "postgres", journal: record, openings: []error{cause}}}
	canceled := make(chan struct{})
	component := fakeComponent{"http", func(ctx context.Context) error {
		err := waitForCancel(ctx)
		close(canceled)
		return err
	}}
	service, _ := newTestService(resources, []Component{component})
	err := service.Run(context.Background())
	<-canceled
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "postgres: ") {
		t.Fatalf("Run = %v", err)
	}
	if got := record.list(); !slices.Equal(got, []string{"open a", "close a"}) {
		t.Fatalf("order = %v", got)
	}
}

func TestService_Run_ComponentFailureStopsOthers(t *testing.T) {
	stopped := make(chan struct{})
	failing := fakeComponent{"a", func(context.Context) error { return errors.New("listener closed") }}
	other := fakeComponent{"b", func(ctx context.Context) error {
		err := waitForCancel(ctx)
		close(stopped)
		return err
	}}
	service, _ := newTestService(nil, []Component{failing, other})
	err := service.Run(context.Background())
	<-stopped
	if err == nil || !strings.Contains(err.Error(), "a: listener closed") || strings.Contains(err.Error(), "b:") {
		t.Fatalf("Run = %v", err)
	}
}

func TestService_Run_CloseTimeout(t *testing.T) {
	blocking := &fakeResource{name: "kafka", journal: &journal{}, close: waitForCancel}
	waiter := &fakeWaiter{}
	service := NewService(RunDependencies{
		Resources: []Resource{blocking}, ShutdownTimeout: 20 * time.Millisecond, Backoff: secondsBackoff, Clock: waiter,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := service.Run(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "kafka: ") {
		t.Fatalf("Run = %v", err)
	}
}

func TestService_Run_NotifiesShutdown(t *testing.T) {
	notifier := &countingNotifier{}
	observed := make(chan int32, 1)
	started := make(chan struct{})
	component := fakeComponent{"http", func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		observed <- notifier.count.Load()
		return ctx.Err()
	}}
	service, _ := newTestService(nil, []Component{component}, notifier)
	cancel, done := runInBackground(service)
	<-started
	cancel()
	if err := <-done; err != nil || <-observed != 1 || notifier.count.Load() != 1 {
		t.Fatalf("Run = %v, notified %d", err, notifier.count.Load())
	}
}

func TestService_Run_ErrorsNamed(t *testing.T) {
	failing := fakeComponent{"consumer", func(context.Context) error { return errors.New("boom") }}
	service, _ := newTestService(nil, []Component{failing})
	if err := service.Run(context.Background()); err == nil || err.Error() != "consumer: boom" {
		t.Fatalf("Run = %v", err)
	}
}

func TestService_Run_RetriesUnavailableOpen(t *testing.T) {
	record := &journal{}
	started := make(chan struct{})
	resource := &fakeResource{name: "redis", journal: record, openings: []error{outageError{}, outageError{}}, gate: started}
	component := fakeComponent{"http", func(ctx context.Context) error {
		close(started)
		return waitForCancel(ctx)
	}}
	service, waiter := newTestService([]Resource{resource}, []Component{component})
	cancel, done := runInBackground(service)
	for len(record.list()) < 1 {
		runtime.Gosched()
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	if !slices.Equal(waiter.delays, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("delays = %v", waiter.delays)
	}
}

func TestService_Run_StopsRetryingWhenCanceled(t *testing.T) {
	never := make(chan time.Time)
	blocked := &blockingWaiter{asked: make(chan struct{}), fired: never}
	resource := &fakeResource{name: "redis", journal: &journal{}, openings: []error{outageError{}}}
	service := NewService(RunDependencies{
		Resources: []Resource{resource}, ShutdownTimeout: time.Second, Backoff: secondsBackoff, Clock: blocked,
	})
	cancel, done := runInBackground(service)
	<-blocked.asked
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func TestService_Run_OpenFailsAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	resource := &cancelingResource{cancel: cancel}
	service, _ := newTestService([]Resource{resource}, nil)
	if err := service.Run(ctx); err != nil {
		t.Fatalf("Run = %v", err)
	}
}

type blockingWaiter struct {
	asked chan struct{}
	fired chan time.Time
}

func (w *blockingWaiter) After(time.Duration) <-chan time.Time {
	close(w.asked)
	return w.fired
}

type cancelingResource struct {
	cancel context.CancelFunc
}

func (r *cancelingResource) Name() string { return "oidc" }

func (r *cancelingResource) Open(context.Context) error {
	r.cancel()
	return errors.New("discovery failed")
}

func (r *cancelingResource) Close(context.Context) error { return nil }
