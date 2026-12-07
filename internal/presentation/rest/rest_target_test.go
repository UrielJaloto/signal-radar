package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/services/discovery"
)

type fakeTargets struct {
	filter  discovery.TargetFilter
	created discovery.TargetInput
	changed discovery.StateInput
	failure error
}

func buildRestTarget(state string, failures int) target.Target {
	restored, _ := target.RestoreTarget(target.Snapshot{
		Format: target.FormatLever, Reference: "acme", Origin: target.OriginConfigured, State: state,
		ChangedAt: time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC), Health: target.Health{ConsecutiveFailures: failures, Items: 3},
	})
	return restored
}

func (f *fakeTargets) ListTargets(_ context.Context, _ actor.Actor, filter discovery.TargetFilter) ([]target.Target, error) {
	f.filter = filter
	return []target.Target{buildRestTarget(target.StateActive, 4)}, f.failure
}

func (f *fakeTargets) CreateTarget(_ context.Context, _ actor.Actor, input discovery.TargetInput) (target.Target, error) {
	f.created = input
	return buildRestTarget(target.StateCandidate, 0), f.failure
}

func (f *fakeTargets) ChangeTargetState(_ context.Context, _ actor.Actor, input discovery.StateInput) (target.Target, error) {
	f.changed = input
	return buildRestTarget(input.State, 0), f.failure
}

func TestTargetController_List_WithHealth(t *testing.T) {
	targets := &fakeTargets{}
	response := serve(http.HandlerFunc(NewTargetHandler(targets).ListTargets), resourceRequest(t, http.MethodGet, "/v1/targets?state=active&origin=configured", ""))
	var body listResponse[targetResponse]
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || response.Code != http.StatusOK {
		t.Fatalf("list = %d %s", response.Code, response.Body)
	}
	listed := body.Items[0]
	if targets.filter != (discovery.TargetFilter{State: "active", Origin: "configured"}) || listed.ConsecutiveFailures != 4 || listed.Items != 3 || listed.LastSuccessAt != nil || listed.ChangedAt == nil {
		t.Fatalf("filter = %+v, listed = %+v", targets.filter, listed)
	}
}

func TestTargetController_Create(t *testing.T) {
	targets := &fakeTargets{}
	response := serve(http.HandlerFunc(NewTargetHandler(targets).CreateTarget), resourceRequest(t, http.MethodPost, "/v1/targets", `{"format":"lever","reference":"acme"}`))
	if response.Code != http.StatusCreated || response.Header().Get("Location") != "/v1/targets/lever/acme" || targets.created != (discovery.TargetInput{Format: "lever", Reference: "acme"}) {
		t.Fatalf("create = %d %v", response.Code, response.Header())
	}
}

func TestTargetController_Create_MemberRole(t *testing.T) {
	response := serve(http.HandlerFunc(NewTargetHandler(&fakeTargets{failure: discovery.ErrForbidden}).CreateTarget), resourceRequest(t, http.MethodPost, "/v1/targets", `{"format":"lever","reference":"acme"}`))
	if response.Code != http.StatusForbidden {
		t.Fatalf("member = %d", response.Code)
	}
}

func TestTargetController_Create_InvalidSlug(t *testing.T) {
	response := serve(http.HandlerFunc(NewTargetHandler(&fakeTargets{failure: target.ErrInvalidTarget}).CreateTarget), resourceRequest(t, http.MethodPost, "/v1/targets", `{"format":"greenhouse","reference":"a/b"}`))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("invalid slug = %d", response.Code)
	}
}

func TestTargetController_ChangeState(t *testing.T) {
	targets := &fakeTargets{}
	request := withPathValue(withPathValue(resourceRequest(t, http.MethodPatch, "/v1/targets/lever/acme", `{"state":"paused"}`), "format", "lever"), "reference", "acme")
	response := serve(http.HandlerFunc(NewTargetHandler(targets).ChangeTargetState), request)
	if response.Code != http.StatusOK || targets.changed != (discovery.StateInput{Format: "lever", Reference: "acme", State: "paused"}) {
		t.Fatalf("change = %d, input = %+v", response.Code, targets.changed)
	}
}

func TestTargetController_Errors(t *testing.T) {
	cases := []struct {
		failure error
		status  int
	}{
		{failure: discovery.ErrUnknownTarget, status: http.StatusNotFound},
		{failure: target.ErrInvalidTargetTransition, status: http.StatusConflict},
		{failure: discovery.ErrTargetExists, status: http.StatusConflict},
		{failure: discovery.ErrInvalidFilter, status: http.StatusBadRequest},
	}
	for _, testCase := range cases {
		handler := NewTargetHandler(&fakeTargets{failure: testCase.failure})
		if response := serve(http.HandlerFunc(handler.ChangeTargetState), resourceRequest(t, http.MethodPatch, "/v1/targets/lever/acme", `{"state":"paused"}`)); response.Code != testCase.status {
			t.Fatalf("%v: change = %d", testCase.failure, response.Code)
		}
		if response := serve(http.HandlerFunc(handler.ListTargets), resourceRequest(t, http.MethodGet, "/v1/targets", "")); response.Code != testCase.status {
			t.Fatalf("%v: list = %d", testCase.failure, response.Code)
		}
	}
	handler := NewTargetHandler(&fakeTargets{})
	for _, call := range []http.HandlerFunc{handler.CreateTarget, handler.ChangeTargetState} {
		if response := serve(call, resourceRequest(t, http.MethodPost, "/v1/targets", "{")); response.Code != http.StatusBadRequest {
			t.Fatalf("malformed = %d", response.Code)
		}
	}
}
