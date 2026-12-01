package webhookhttp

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

type Guard struct {
	allowedPrefixes []netip.Prefix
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

type guardedDialer struct {
	guard      Guard
	lookupHost func(ctx context.Context, network, host string) ([]netip.Addr, error)
	dialer     *net.Dialer
}

func (d *guardedDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("splitting webhook address: %w", err)
	}
	candidates, err := d.lookupHost(ctx, "ip", host)
	if err != nil {
		return nil, fmt.Errorf("resolving webhook host: %w", err)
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
