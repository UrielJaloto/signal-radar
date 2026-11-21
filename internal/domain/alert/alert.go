package alert

import (
	"net/netip"
	"slices"
)

const (
	KindMatch = "match"
	KindSpike = "spike"
)

var knownKinds = []string{KindMatch, KindSpike}

var specialScopes = []func(netip.Addr) bool{
	netip.Addr.IsLoopback,
	netip.Addr.IsPrivate,
	netip.Addr.IsLinkLocalUnicast,
	netip.Addr.IsLinkLocalMulticast,
	netip.Addr.IsInterfaceLocalMulticast,
	netip.Addr.IsUnspecified,
	netip.Addr.IsMulticast,
}

var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("fc00::/7"),
}

func IsBlockedAddress(address netip.Addr) bool {
	if !address.IsValid() {
		return true
	}
	unmapped := address.Unmap()
	return hasSpecialScope(unmapped) || isInBlockedPrefix(unmapped)
}

func hasSpecialScope(address netip.Addr) bool {
	return slices.ContainsFunc(specialScopes, func(isInScope func(netip.Addr) bool) bool { return isInScope(address) })
}

func isInBlockedPrefix(address netip.Addr) bool {
	return slices.ContainsFunc(blockedPrefixes, func(prefix netip.Prefix) bool { return prefix.Contains(address) })
}
