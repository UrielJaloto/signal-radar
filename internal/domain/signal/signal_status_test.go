package signal

import (
	"errors"
	"testing"
)

func TestValidateTriageStatus_Cases(t *testing.T) {
	cases := map[string]error{
		StatusNew: nil, StatusDone: nil, StatusDismissed: nil,
		StatusWithdrawn: ErrInvalidStatus, "archived": ErrInvalidStatus, "": ErrInvalidStatus,
	}
	for status, want := range cases {
		if err := ValidateTriageStatus(status); !errors.Is(err, want) {
			t.Fatalf("%q: error = %v, want %v", status, err, want)
		}
	}
}

func TestIdentifySource_Cases(t *testing.T) {
	cases := []struct {
		source     string
		externalID string
		want       string
	}{
		{source: SourceDocument, externalID: "greenhouse:acme:1", want: "greenhouse"},
		{source: SourceDocument, externalID: "plain-id", want: SourceDocument},
		{source: SourceDocument, externalID: ":empty", want: SourceDocument},
		{source: SourceFeed, externalID: "lever:acme:1", want: SourceFeed},
	}
	for _, testCase := range cases {
		if got := IdentifySource(testCase.source, testCase.externalID); got != testCase.want {
			t.Fatalf("%s %s: got %q, want %q", testCase.source, testCase.externalID, got, testCase.want)
		}
	}
}

func TestStatuses_ListsEveryStoredStatus(t *testing.T) {
	if got := Statuses(); len(got) != 4 || got[0] != StatusNew || got[3] != StatusWithdrawn {
		t.Fatalf("statuses = %v", got)
	}
}
