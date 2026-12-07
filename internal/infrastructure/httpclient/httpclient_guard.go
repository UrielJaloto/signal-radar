package httpclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
)

var ErrBlockedDestination = alert.ErrBlockedDestination

type HostResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type Guard struct {
	allowedPrefixes []netip.Prefix
}

type GuardedDialer struct {
	guard    Guard
	resolver HostResolver
	dialer   *net.Dialer
}

func NewGuard(allowedPrefixes []netip.Prefix) Guard {
	return Guard{allowedPrefixes: slices.Clone(allowedPrefixes)}
}

func (g Guard) CheckAddress(address netip.Addr) error {
	unmapped := address.Unmap()
	if slices.ContainsFunc(g.allowedPrefixes, func(prefix netip.Prefix) bool { return prefix.Contains(unmapped) }) {
		return nil
	}
	if alert.IsBlockedAddress(address) {
		return fmt.Errorf("%w: %s", ErrBlockedDestination, address)
	}
	return nil
}

func NewGuardedDialer(guard Guard, resolver HostResolver) *GuardedDialer {
	return &GuardedDialer{guard: guard, resolver: resolver, dialer: &net.Dialer{Timeout: dialTimeout}}
}

func (d *GuardedDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("splitting destination address: %w", err)
	}
	candidates, err := d.resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, fmt.Errorf("resolving destination host: %w", err)
	}
	var failures []error
	for _, candidate := range candidates {
		if refusal := d.guard.CheckAddress(candidate); refusal != nil {
			failures = append(failures, refusal)
			continue
		}
		connection, err := d.dialer.DialContext(ctx, network, net.JoinHostPort(candidate.Unmap().String(), port))
		if err == nil {
			return connection, nil
		}
		failures = append(failures, err)
	}
	if len(failures) == 0 {
		return nil, fmt.Errorf("%w: %s resolves to no address", ErrBlockedDestination, host)
	}
	return nil, errors.Join(failures...)
}
