package audit

import (
	"errors"
	"net/netip"
	"regexp"
	"testing"
	"time"
)

func validInput() EntryInput {
	return EntryInput{
		ID: "a1", TenantID: "t1", ActorID: "u1", Action: ActionWatchCreated, ResourceID: "w1",
		RequestID: "r1", ClientAddress: netip.MustParseAddr("203.0.113.7"),
		OccurredAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
}

func TestNewEntry_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *EntryInput)
		err    error
	}{
		{name: "valid", change: func(*EntryInput) {}},
		{name: "unknown action", change: func(input *EntryInput) { input.Action = "watch.exploded" }, err: ErrUnknownAction},
		{name: "empty tenant", change: func(input *EntryInput) { input.TenantID = "" }, err: ErrIncompleteEntry},
		{name: "empty actor", change: func(input *EntryInput) { input.ActorID = "" }, err: ErrIncompleteEntry},
		{name: "empty request id", change: func(input *EntryInput) { input.RequestID = "" }, err: ErrIncompleteEntry},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validInput()
			testCase.change(&input)
			entry, err := NewEntry(input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && entryInput(entry) != input {
				t.Fatalf("entry = %+v, want %+v", entryInput(entry), input)
			}
		})
	}
}

func entryInput(entry Entry) EntryInput {
	return EntryInput{
		ID: entry.ID(), TenantID: entry.TenantID(), ActorID: entry.ActorID(), Action: entry.Action(),
		ResourceID: entry.ResourceID(), RequestID: entry.RequestID(), ClientAddress: entry.ClientAddress(),
		OccurredAt: entry.OccurredAt(),
	}
}

func TestNewEntry_AcceptsEveryAction(t *testing.T) {
	actionPattern := regexp.MustCompile(`^[a-z_]+\.[a-z_]+$`)
	actions := []string{
		ActionWatchCreated, ActionWatchUpdated, ActionWatchDeleted,
		ActionAlertRuleCreated, ActionAlertRuleUpdated, ActionAlertRuleDeleted, ActionAlertRuleDisabled,
		ActionAPIKeyCreated, ActionAPIKeyRevoked,
		ActionMemberInvited, ActionMemberRoleChanged, ActionMemberRemoved, ActionMemberJoined,
		ActionTenantCreated,
	}
	distinct := map[string]bool{}
	for _, action := range actions {
		distinct[action] = true
		if !actionPattern.MatchString(action) {
			t.Errorf("action %q does not match %s", action, actionPattern)
		}
		input := validInput()
		input.Action = action
		if _, err := NewEntry(input); err != nil {
			t.Errorf("action %q rejected: %v", action, err)
		}
	}
	if len(distinct) != 14 {
		t.Fatalf("distinct actions = %d, want 14", len(distinct))
	}
}
