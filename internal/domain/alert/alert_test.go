package alert

import (
	"net/netip"
	"testing"
)

func TestIsBlockedAddress_Cases(t *testing.T) {
	cases := []struct {
		address string
		want    bool
	}{
		{address: "127.0.0.1", want: true},
		{address: "10.1.2.3", want: true},
		{address: "172.16.0.1", want: true},
		{address: "192.168.1.1", want: true},
		{address: "100.64.0.1", want: true},
		{address: "169.254.169.254", want: true},
		{address: "::1", want: true},
		{address: "fc00::1", want: true},
		{address: "fe80::1", want: true},
		{address: "0.0.0.0", want: true},
		{address: "::ffff:127.0.0.1", want: true},
		{address: "192.0.2.1", want: true},
		{address: "198.18.0.1", want: true},
		{address: "240.0.0.1", want: true},
		{address: "255.255.255.255", want: true},
		{address: "64:ff9b::a9fe:a9fe", want: true},
		{address: "2002:7f00:1::", want: true},
		{address: "2001:0:4136::1", want: true},
		{address: "8.8.8.8", want: false},
		{address: "2606:4700::1111", want: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.address, func(t *testing.T) {
			if got := IsBlockedAddress(netip.MustParseAddr(testCase.address)); got != testCase.want {
				t.Fatalf("IsBlockedAddress = %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestIsBlockedAddress_InvalidAddress(t *testing.T) {
	if !IsBlockedAddress(netip.Addr{}) {
		t.Fatal("the zero address is not blocked")
	}
}
