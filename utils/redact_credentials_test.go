package utils

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// RedactCredentials withholds credentials and keeps everything else: a gRPC method name and a type
// url, which RedactSecrets cuts as if they were urls, come back as written (MAG-5129).
func TestRedactCredentials(t *testing.T) {
	const key = "mag5129-credentials-key-4f1a"
	RegisterSecrets(key)
	for _, tc := range []struct{ name, in, want string }{
		{"a method name", "sui.rpc.v2.LedgerService/GetObject", "sui.rpc.v2.LedgerService/GetObject"},
		{"a type url", "type.googleapis.com/google.rpc.ErrorInfo", "type.googleapis.com/google.rpc.ErrorInfo"},
		{"a help link", "https://docs.sui.io/guides/errors#above-latest", "https://docs.sui.io/guides/errors#above-latest"},
		{"a registered key, anywhere", "api key " + key + " is not allowed", "api key " + RedactedMark + " is not allowed"},
		{"a registered key in a scheme-less path", "node.example/v2/" + key, "node.example/v2/" + RedactedMark},
		{"userinfo", "https://user:p4ssw0rd@node.example/v2/x", "https://node.example/v2/x"},
		{"a key-like path segment", "https://mainnet.infura.io/v3/9aa3d95b3bc440fa88ea12eaa4456161", "https://mainnet.infura.io/v3/" + RedactedMark},
		{"a credential query parameter", "https://node.example/rpc?apikey=abc&chain=sui", "https://node.example/rpc?apikey=" + RedactedMark + "&chain=sui"},
		{"a key-like query value", "https://node.example/rpc?k=9aa3d95b3bc4&chain=sui", "https://node.example/rpc?k=" + RedactedMark + "&chain=sui"},
		{"a url inside text", "called https://u:p@node.example/x?token=t1 and failed", "called https://node.example/x?token=" + RedactedMark + " and failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RedactCredentials(tc.in))
		})
	}
	clean := []byte("type.googleapis.com/google.rpc.ErrorInfo")
	require.Same(t, &clean[0], &RedactCredentialsBytes(clean)[0], "bytes with nothing to withhold come back as they are")
}
