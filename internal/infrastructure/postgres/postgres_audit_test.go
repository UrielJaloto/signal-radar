package postgres

import (
	"net/netip"
	"testing"
)

func TestParseOptionalAddress_Cases(t *testing.T) {
	valid, invalid := "203.0.113.7", "not-an-address"
	if address, err := parseOptionalAddress(nil); err != nil || address.IsValid() {
		t.Fatalf("missing address = %v, error = %v", address, err)
	}
	if address, err := parseOptionalAddress(&valid); err != nil || address != netip.MustParseAddr(valid) {
		t.Fatalf("address = %v, error = %v", address, err)
	}
	if _, err := parseOptionalAddress(&invalid); err == nil {
		t.Fatal("invalid address parsed")
	}
}
