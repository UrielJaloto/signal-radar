package signal

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewWithdrawal_Cases(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		source     string
		externalID string
		at         time.Time
		err        error
	}{
		{name: "valid", source: SourceDocument, externalID: "greenhouse:acme:1", at: at},
		{name: "unknown source", source: "reddit", externalID: "1", at: at, err: ErrInvalidSource},
		{name: "empty external id", source: SourceIssue, externalID: "", at: at, err: ErrInvalidExternalID},
		{name: "513-byte external id", source: SourceIssue, externalID: strings.Repeat("x", 513), at: at, err: ErrInvalidExternalID},
		{name: "zero time", source: SourceIssue, externalID: "1", err: ErrMissingWithdrawnAt},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			withdrawal, err := NewWithdrawal(testCase.source, testCase.externalID, testCase.at)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err != nil {
				return
			}
			isExpected := withdrawal.Source() == testCase.source && withdrawal.ExternalID() == testCase.externalID &&
				withdrawal.Fingerprint() == CalculateFingerprint(testCase.source, testCase.externalID) && withdrawal.WithdrawnAt().Equal(at)
			if !isExpected {
				t.Fatalf("withdrawal = %+v", withdrawal)
			}
		})
	}
}
