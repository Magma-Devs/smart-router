package common

import (
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// MAG-5200: only the router's own addresses go (its end of a connection, and the DNS server of a
// failed lookup); the node's end, the operation and the kind of failure stay, and a dial, which
// names only the node's end, is not changed.
func TestWithoutRouterAddresses(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{
			`Post "https://node.example.com/[redacted]": read tcp 10.42.1.188:58708->203.0.113.7:443: read: connection reset by peer`,
			`Post "https://node.example.com/[redacted]": read tcp 203.0.113.7:443: read: connection reset by peer`,
		},
		{"write tcp 10.42.7.9:51234->34.160.1.1:443: write: broken pipe", "write tcp 34.160.1.1:443: write: broken pipe"},
		{"read tcp4 127.0.0.1:55823->127.0.0.1:18802: read: connection reset by peer", "read tcp4 127.0.0.1:18802: read: connection reset by peer"},
		{"read tcp [fd00::7]:51234->[2600:1901::1]:443: read: connection reset by peer", "read tcp [2600:1901::1]:443: read: connection reset by peer"},
		{"read tcp [fe80::1%eth0]:51234->[fe80::2%eth0]:443: read: connection reset by peer", "read tcp [fe80::2%eth0]:443: read: connection reset by peer"},
		{
			"wrapped: read tcp 10.42.1.188:58708->203.0.113.7:443: read: connection reset by peer; read tcp 10.42.1.188:58708->203.0.113.7:443: read: connection reset by peer",
			"wrapped: read tcp 203.0.113.7:443: read: connection reset by peer; read tcp 203.0.113.7:443: read: connection reset by peer",
		},
		{"dial tcp: lookup node.example.com on 10.43.0.10:53: no such host", "dial tcp: lookup node.example.com: no such host"},
		{"dial tcp: lookup node.example.com on [fd00::a]:53: server misbehaving", "dial tcp: lookup node.example.com: server misbehaving"},
		{"dial tcp 10.43.72.221:18711: connect: connection refused", "dial tcp 10.43.72.221:18711: connect: connection refused"},
		{"dial tcp: lookup node.example.com: no such host", "dial tcp: lookup node.example.com: no such host"},
		{"error reading from server: EOF", "error reading from server: EOF"},
		{"range 10.0.0.1->10.0.0.9 in a message", "range 10.0.0.1->10.0.0.9 in a message"},
	} {
		require.Equal(t, tc.want, WithoutRouterAddresses(tc.in), tc.in)
	}
}

// The errors are built by Go's net package rather than written by hand, so a change in how Go
// writes them fails here instead of letting the router's address through.
func TestWithoutRouterAddresses_GoNetErrors(t *testing.T) {
	read := &net.OpError{
		Op:     "read",
		Net:    "tcp",
		Source: &net.TCPAddr{IP: net.ParseIP("10.42.1.188"), Port: 58708},
		Addr:   &net.TCPAddr{IP: net.ParseIP("203.0.113.7"), Port: 443},
		Err:    errors.New("connection reset by peer"),
	}
	require.Equal(t, "read tcp 203.0.113.7:443: connection reset by peer", WithoutRouterAddresses(read.Error()))

	read6 := &net.OpError{
		Op:     "read",
		Net:    "tcp",
		Source: &net.TCPAddr{IP: net.ParseIP("fd00::7"), Port: 51234},
		Addr:   &net.TCPAddr{IP: net.ParseIP("2600:1901::1"), Port: 443},
		Err:    errors.New("connection reset by peer"),
	}
	require.Equal(t, "read tcp [2600:1901::1]:443: connection reset by peer", WithoutRouterAddresses(read6.Error()))

	lookup := &net.OpError{
		Op:  "dial",
		Net: "tcp",
		Err: &net.DNSError{Err: "no such host", Name: "node.example.com", Server: "10.43.0.10:53", IsNotFound: true},
	}
	require.Equal(t, "dial tcp: lookup node.example.com: no such host", WithoutRouterAddresses(lookup.Error()))
}
