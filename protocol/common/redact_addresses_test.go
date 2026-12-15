package common

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/url"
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
		// The router's own sentences that say "lookup" name no host, and stay as they are.
		{"no answer from upstream: DNS lookup failed", "no answer from upstream: DNS lookup failed"},
		{"gRPC descriptor lookup outlived the relay, continuing in background: context deadline exceeded", "gRPC descriptor lookup outlived the relay, continuing in background: context deadline exceeded"},
	} {
		require.Equal(t, tc.want, RedactAddresses(tc.in), tc.in)
	}
}

// MAG-6084: a host that Go's own errors name with no scheme in front of it goes too, whichever node
// it is. Each error is built from Go's own types, so the test reads the text Go writes, not a copy of
// it: a DNS lookup, and the certificate's name check in each of its five forms.
func TestRedactAddresses_HostsGoNamesOnTheirOwn(t *testing.T) {
	certFor := func(names ...string) *x509.Certificate { return &x509.Certificate{DNSNames: names} }
	manyNames := make([]string, 120)
	for i := range manyNames {
		manyNames[i] = fmt.Sprintf("n%d.other-vendor.net", i)
	}
	manyIPs := make([]net.IP, 120)
	for i := range manyIPs {
		manyIPs[i] = net.ParseIP(fmt.Sprintf("2001:db8::%x", i+1))
	}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{
			"certificate valid for other names",
			&url.Error{Op: "Post", URL: "https://node.example.com/v2/SECRETKEY", Err: &tls.CertificateVerificationError{
				Err: x509.HostnameError{Certificate: certFor("*.other-vendor.net", "other-vendor.net"), Host: "node.example.com"},
			}},
			`Post "[address]": tls: failed to verify certificate: x509: certificate is valid for [address], not [address]`,
		},
		{
			"certificate valid for no name",
			x509.HostnameError{Certificate: certFor(), Host: "node.example.com"},
			"x509: certificate is not valid for any names, but wanted to match [address]",
		},
		{
			"certificate with 100 names or more",
			x509.HostnameError{Certificate: certFor(manyNames...), Host: "node.example.com"},
			"x509: certificate is valid for 120 names, but none matched [address]",
		},
		{
			// The certificate pattern reads Go's list of names and no further: text after Go's
			// error that says ", not …" is not taken for the end of that list.
			"certificate with 100 names or more, then text that says not",
			fmt.Errorf("%w; retry budget spent, not retried", x509.HostnameError{Certificate: certFor(manyNames...), Host: "node.example.com"}),
			"x509: certificate is valid for 120 names, but none matched [address]; retry budget spent, not retried",
		},
		{
			"certificate with 100 IP addresses or more, for an IPv6 host",
			x509.HostnameError{Certificate: &x509.Certificate{IPAddresses: manyIPs}, Host: "2001:db8::ffff"},
			"x509: certificate is valid for 120 IP SANs, but none matched [address]",
		},
		{
			"certificate with no IP for an IPv6 host",
			x509.HostnameError{Certificate: certFor("other-vendor.net"), Host: "2001:db8::7"},
			"x509: cannot validate certificate for [address] because it doesn't contain any IP SANs",
		},
		{
			"DNS lookup with its server",
			&url.Error{Op: "Post", URL: "https://node.example.com/v2/SECRETKEY", Err: &net.OpError{Op: "dial", Net: "tcp",
				Err: &net.DNSError{Err: "no such host", Name: "node.example.com", Server: "10.96.0.10:53", IsNotFound: true}}},
			`Post "[address]": dial tcp: lookup [address] on [address]: no such host`,
		},
		{
			"DNS lookup of a single-label host",
			&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "provider-simulator", IsNotFound: true}},
			"dial tcp: lookup [address]: no such host",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactAddresses(tc.err.Error()), tc.err.Error())
		})
	}
}
