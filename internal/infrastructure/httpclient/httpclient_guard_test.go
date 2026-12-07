package httpclient

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
)

type fixedResolver []string

func (r fixedResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	parsed := make([]netip.Addr, 0, len(r))
	for _, address := range r {
		parsed = append(parsed, netip.MustParseAddr(address))
	}
	return parsed, nil
}

type failingResolver struct {
	failure error
}

func (r failingResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, r.failure
}

func TestGuard_CheckAddress_AllowedPrefix(t *testing.T) {
	guard := NewGuard([]netip.Prefix{netip.MustParsePrefix("10.1.0.0/16")})
	if err := guard.CheckAddress(netip.MustParseAddr("10.1.2.3")); err != nil {
		t.Fatalf("allowed error = %v", err)
	}
	if err := guard.CheckAddress(netip.MustParseAddr("10.2.0.1")); !errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("blocked error = %v", err)
	}
}

func TestGuard_CheckAddress_UsesDomainTable(t *testing.T) {
	guard := NewGuard(nil)
	for _, address := range []string{"::ffff:127.0.0.1", "64:ff9b::a9fe:a9fe", "10.0.0.1", "169.254.169.254", "::1"} {
		if err := guard.CheckAddress(netip.MustParseAddr(address)); !errors.Is(err, ErrBlockedDestination) {
			t.Fatalf("%s error = %v", address, err)
		}
	}
	if err := guard.CheckAddress(netip.MustParseAddr("8.8.8.8")); err != nil {
		t.Fatalf("public error = %v", err)
	}
}

func TestGuardedDialer_Errors(t *testing.T) {
	failure := errors.New("no such host")
	dialer := NewGuardedDialer(NewGuard(nil), failingResolver{failure: failure})
	if _, err := dialer.DialContext(t.Context(), "tcp", "no-port"); err == nil {
		t.Fatal("address without port dialed")
	}
	if _, err := dialer.DialContext(t.Context(), "tcp", "hooks.example.com:443"); !errors.Is(err, failure) {
		t.Fatalf("lookup error = %v", err)
	}
	dialer = NewGuardedDialer(NewGuard(nil), fixedResolver{})
	if _, err := dialer.DialContext(t.Context(), "tcp", "hooks.example.com:443"); !errors.Is(err, ErrBlockedDestination) {
		t.Fatalf("empty lookup error = %v", err)
	}
}

func TestGuardedDialer_TriesTheNextAddressWhenOneRefuses(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	refusing, err := net.Listen("tcp", "127.0.0.2:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	_ = refusing.Close()
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	allowed := []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	dialer := NewGuardedDialer(NewGuard(allowed), fixedResolver{"10.0.0.1", "127.0.0.2", "127.0.0.1"})
	connection, err := dialer.DialContext(t.Context(), "tcp", "hooks.example.com:"+port)
	if err != nil {
		t.Fatalf("dial = %v, want the third address", err)
	}
	_ = connection.Close()
	dialer = NewGuardedDialer(NewGuard(allowed), fixedResolver{"10.0.0.1", "127.0.0.2"})
	_, err = dialer.DialContext(t.Context(), "tcp", "hooks.example.com:"+port)
	if !errors.Is(err, ErrBlockedDestination) || !strings.Contains(err.Error(), "127.0.0.2") {
		t.Fatalf("all failing error = %v, want the refusal and the dial failure", err)
	}
}
