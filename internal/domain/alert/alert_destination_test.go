package alert

import (
	"errors"
	"strings"
	"testing"
)

func TestNewDestination_Cases(t *testing.T) {
	cases := []struct {
		raw    string
		reason string
	}{
		{raw: "https://hooks.example.com/x"},
		{raw: "http://hooks.example.com/x", reason: reasonNotHTTPS},
		{raw: "https://user:pw@h.com", reason: reasonUserInformation},
		{raw: "https://10.0.0.1/x", reason: reasonAddressHost},
		{raw: "https://[::1]/", reason: reasonAddressHost},
		{raw: "https://h.com:8080/", reason: reasonPortNotUsable},
		{raw: "https://h.com:8443/"},
		{raw: "https://h.com/" + strings.Repeat("a", 2035), reason: reasonTooLong},
		{raw: "/relative", reason: reasonNotHTTPS},
		{raw: "https:///path", reason: reasonMissingHost},
		{raw: "https://h.com/%zz", reason: reasonUnparsable},
	}
	for _, testCase := range cases {
		t.Run(testCase.raw[:min(len(testCase.raw), 40)], func(t *testing.T) {
			destination, err := NewDestination(testCase.raw)
			if testCase.reason == "" {
				if err != nil || destination.String() != testCase.raw {
					t.Fatalf("destination = %v, error = %v", destination, err)
				}
				return
			}
			if !errors.Is(err, ErrBlockedDestination) || !strings.HasSuffix(err.Error(), testCase.reason) {
				t.Fatalf("error = %v, want reason %q", err, testCase.reason)
			}
		})
	}
}

func TestDestination_Host(t *testing.T) {
	destination, _ := NewDestination("https://hooks.example.com:8443/x")
	if destination.Host() != "hooks.example.com" {
		t.Fatalf("host = %q", destination.Host())
	}
}
