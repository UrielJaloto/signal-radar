package provisioning

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

type fakeSteps struct {
	calls    []string
	failures map[string]error
}

func (f *fakeSteps) Migrate(context.Context) ([]string, error) {
	f.calls = append(f.calls, "migrate")
	return []string{"0001_tenants.sql"}, f.failures["migrate"]
}

func (f *fakeSteps) ProvisionTopics(context.Context) error {
	f.calls = append(f.calls, "topics")
	return f.failures["topics"]
}

func (f *fakeSteps) ProvisionObjects(context.Context) error {
	f.calls = append(f.calls, "objects")
	return f.failures["objects"]
}

func TestService_Run_ProvisionsInOrder(t *testing.T) {
	steps := &fakeSteps{}
	if err := NewService(steps, steps, steps).Run(context.Background()); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if !slices.Equal(steps.calls, []string{"migrate", "topics", "objects"}) {
		t.Fatalf("calls = %v", steps.calls)
	}
}

func TestService_Run_StopsAtFailedStep(t *testing.T) {
	cause := errors.New("connection refused")
	cases := []struct {
		failing string
		prefix  string
		calls   []string
	}{
		{"migrate", "migrations: ", []string{"migrate"}},
		{"topics", "topics: ", []string{"migrate", "topics"}},
		{"objects", "objects: ", []string{"migrate", "topics", "objects"}},
	}
	for _, testCase := range cases {
		steps := &fakeSteps{failures: map[string]error{testCase.failing: cause}}
		err := NewService(steps, steps, steps).Run(context.Background())
		if !errors.Is(err, cause) || !strings.HasPrefix(err.Error(), testCase.prefix) || !slices.Equal(steps.calls, testCase.calls) {
			t.Fatalf("%s: %v, calls %v", testCase.failing, err, steps.calls)
		}
	}
}
