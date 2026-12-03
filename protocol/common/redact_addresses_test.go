package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// MAG-5200: the router's own error reply names no address: a url goes whole, host and key with it,
// and every IP address, the node's and the router's, goes with its port.
func TestRedactAddresses(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{
			`http request failed: Post "https://node.example.com/v2/SECRETKEY": write tcp 10.42.1.188:58708->203.0.113.7:443: write: broken pipe`,
			`http request failed: Post "[address]": write tcp [address]->[address]: write: broken pipe`,
		},
		{
			`Post "https://node.example.com/rpc?apikey=SECRETKEY": tls: failed to verify certificate: x509: certificate signed by unknown authority`,
			`Post "[address]": tls: failed to verify certificate: x509: certificate signed by unknown authority`,
		},
		{`Get "wss://node.example.com/ws/SECRETKEY": dial tcp 203.0.113.7:443: i/o timeout`, `Get "[address]": dial tcp [address]: i/o timeout`},
		{"read tcp [fd00::7]:51234->[2600:1901::1]:443: read: connection reset by peer", "read tcp [address]->[address]: read: connection reset by peer"},
		{"No pairings available.", "No pairings available."},
		{"block 1.2.3 of version 10.0", "block 1.2.3 of version 10.0"},
	} {
		require.Equal(t, tc.want, RedactAddresses(tc.in), tc.in)
	}
}
