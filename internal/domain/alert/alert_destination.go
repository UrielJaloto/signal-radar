package alert

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
)

const (
	maximumDestinationBytes = 2048
	destinationScheme       = "https"
)

const (
	reasonTooLong         = "longer than 2048 bytes"
	reasonUnparsable      = "not a URL"
	reasonNotHTTPS        = "scheme is not https"
	reasonUserInformation = "contains user info"
	reasonMissingHost     = "missing host"
	reasonAddressHost     = "host is an IP address"
	reasonPortNotUsable   = "port is not 443 or 8443"
)

var ErrBlockedDestination = errors.New("blocked alert destination")

var allowedPorts = []string{"", "443", "8443"}

type destinationCheck struct {
	reason      string
	isViolation func(destination *url.URL) bool
}

var destinationChecks = []destinationCheck{
	{reason: reasonNotHTTPS, isViolation: func(destination *url.URL) bool { return destination.Scheme != destinationScheme }},
	{reason: reasonUserInformation, isViolation: func(destination *url.URL) bool { return destination.User != nil }},
	{reason: reasonMissingHost, isViolation: func(destination *url.URL) bool { return destination.Hostname() == "" }},
	{reason: reasonAddressHost, isViolation: isAddressHost},
	{reason: reasonPortNotUsable, isViolation: func(destination *url.URL) bool { return !slices.Contains(allowedPorts, destination.Port()) }},
}

type Destination struct {
	url *url.URL
}

func NewDestination(raw string) (Destination, error) {
	if len(raw) > maximumDestinationBytes {
		return Destination{}, wrapBlockedReason(reasonTooLong)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return Destination{}, wrapBlockedReason(reasonUnparsable)
	}
	for _, check := range destinationChecks {
		if check.isViolation(parsed) {
			return Destination{}, wrapBlockedReason(check.reason)
		}
	}
	return Destination{url: parsed}, nil
}

func wrapBlockedReason(reason string) error {
	return fmt.Errorf("%w: %s", ErrBlockedDestination, reason)
}

func isAddressHost(destination *url.URL) bool {
	_, err := netip.ParseAddr(destination.Hostname())
	return err == nil
}

func (d Destination) Host() string {
	return d.url.Hostname()
}

func (d Destination) String() string {
	return d.url.String()
}
