package utils

import (
	"errors"
	"fmt"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedactURL(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		// The shapes upstream vendors actually use for api keys.
		{"key in path", "https://eth-mainnet.example.com/v2/AbC123SecretKey", "https://eth-mainnet.example.com/[redacted]"},
		{"key as whole path", "https://node.example.com/AbC123SecretKey", "https://node.example.com/[redacted]"},
		{"key in query", "https://node.example.com/rpc?apikey=AbC123SecretKey", "https://node.example.com/[redacted]"},
		{"key in userinfo", "https://user:s3cr3t@node.example.com/rpc", "https://node.example.com/[redacted]"},
		{"userinfo only", "https://user:s3cr3t@node.example.com", "https://node.example.com"},
		{"key in fragment", "https://node.example.com#AbC123SecretKey", "https://node.example.com/[redacted]"},
		{"scheme-less with key", "node.example.com/v2/AbC123SecretKey", "node.example.com/[redacted]"},

		// Nothing secret to remove — these must survive intact so logs stay useful.
		{"host only", "https://node.example.com", "https://node.example.com"},
		{"host and port", "grpc://node.example.com:9090", "grpc://node.example.com:9090"},
		{"trailing slash", "https://node.example.com/", "https://node.example.com/"},
		{"ws host and port", "wss://node.example.com:443", "wss://node.example.com:443"},
		{"scheme-less host and port", "node.example.com:9090", "node.example.com:9090"},
		{"empty", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, RedactURL(tt.in))
		})
	}
}

func TestRedactSecrets_LeavesNonURLTextAlone(t *testing.T) {
	// Anchoring on "://" is what keeps prose, listen addresses and dial errors
	// readable. A regression here makes every log line worse.
	for _, s := range []string{
		"failed relay, insufficient results",
		"dial tcp 10.0.0.7:443: connect: connection refused",
		"prometheus endpoint listening 0.0.0.0:7779",
		"provider eth-primary-1 blocked",
		"eth-primary-1",
		"provider@harvestGenProvider",
		"cosmos1abcdefghijklmnop",
		"ep:8545",
		"",
	} {
		assert.Equal(t, s, RedactSecrets(s))
	}
}

// A gRPC method's full name, "pkg.Service/Method", reads like a scheme-less url to the url pass: a
// dotted host and a path. One right after the "/" a gRPC path starts with, a lowercase package, a
// service and a method that start with a capital, a method of letters and "_" only, and nothing after
// it, is left whole. Anything else with a host and a path is still redacted.
func TestRedactSecrets_AGRPCMethodNameIsNotAURL(t *testing.T) {
	withConfiguredSecrets(t)
	for _, s := range []string{
		"Method /routertest.v1.BlockService/GetLatestBlock is not allowed",
		`unknown method "/cosmos.tx.v1beta1.Service/BroadcastTx"`,
		"/sui.rpc.v2.LedgerService/GetObject: not served",
		"no endpoint serves /cosmos.base.tendermint.v1beta1.Service/GetLatestBlock.",
		"{method:/grpc.health.v1.Health/Check,code:12}",
		"/cosmos.bank.v1beta1.Query/Balance and /cosmos.bank.v1beta1.Query/AllBalances",
		"/tendermint.abci.ABCI/Info",
	} {
		assert.Equal(t, s, RedactSecrets(s))
	}

	for _, tc := range []struct{ in, want string }{
		// No "/" before the name.
		{"policy #0 cosmos.bank.v1beta1.Query/Balance", "policy #0 cosmos.bank.v1beta1.Query/[redacted]"},
		{"dial node.example.Io/Abcdefgh failed", "dial node.example.Io/[redacted] failed"},
		{"dial node.example.Io/Zp7wNa4Ks8Dj1Fh6 failed", "dial node.example.Io/[redacted] failed"},
		{"post to rpc.provider.Com/AbCdEf0123456789xyz: EOF", "post to rpc.provider.Com/[redacted] EOF"},
		{"eth.Getblock.IO/K7mQ2xR9vT4wY8zB3nH6jL5pD:", "eth.Getblock.IO/[redacted]"},
		// A digit in the last segment.
		{"dial /node.example.Io/Zp7wNa4Ks8Dj1Fh6 failed", "dial /node.example.Io/[redacted] failed"},
		{"post to /rpc.provider.Com/AbCdEf0123456789xyz: EOF", "post to /rpc.provider.Com/[redacted] EOF"},
		{"/eth.Getblock.IO/K7mQ2xR9vT4wY8zB3nH6jL5pD:", "/eth.Getblock.IO/[redacted]"},
		{"/pkg.v1.Service/Get2", "/pkg.v1.Service/[redacted]"},
		// Not the shape.
		{"//node.example.com/Abcdefgh", "//node.example.com/[redacted]"},
		{"/NODE.EXAMPLE.COM/Abcdefgh", "/NODE.EXAMPLE.COM/[redacted]"},
		{"/node-1.example.Service/Abcdefgh", "/node-1.example.Service/[redacted]"},
		{"/node.eth-main.Service/Abcdefgh", "/node.eth-main.Service/[redacted]"},
		{"/10.0.0.1/Abcdefgh", "/10.0.0.1/[redacted]"},
		{"/pkg.v1.Service/Method/Abcdefgh", "/pkg.v1.Service/[redacted]"},
		{"/pkg.v1.Service/Method?k=Abcdefgh", "/pkg.v1.Service/[redacted]"},
		{"/pkg.v1.Service/Method#Abcdefgh", "/pkg.v1.Service/[redacted]"},
		{"/pkg.v1.Service:443/Method", "/pkg.v1.Service:443/[redacted]"},
		{"/pkg.v1.Service/method", "/pkg.v1.Service/[redacted]"},
		{"/pkg.v1.service/Method", "/pkg.v1.service/[redacted]"},
		{"/pkg.v1.Service/Method.Abcdefgh", "/pkg.v1.Service/[redacted]"},
		{"https://pkg.v1.Service/Method", "https://pkg.v1.Service/[redacted]"},
		{"node.example.com/v2/Zp7wNa4Ks8Dj1Fh6", "node.example.com/[redacted]"},
	} {
		assert.Equal(t, tc.want, RedactSecrets(tc.in), tc.in)
	}
}

func TestRedactSecrets_RedactsEmbeddedURLs(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			// The exact shape net/http produces, quotes included.
			name: "url.Error message",
			in:   `Post "https://eth-mainnet.example.com/v2/SecretKey123": read tcp 10.0.0.1:53422->1.2.3.4:443: connection reset by peer`,
			want: `Post "https://eth-mainnet.example.com/[redacted]": read tcp 10.0.0.1:53422->1.2.3.4:443: connection reset by peer`,
		},
		{
			name: "two urls in one message",
			in:   "failed https://a.example.com/v2/KEY1 then https://b.example.com/v3/KEY2",
			want: "failed https://a.example.com/[redacted] then https://b.example.com/[redacted]",
		},
		{
			name: "url in attribute-style text",
			in:   "{url:https://node.example.com/v2/SecretKey123,method:eth_call}",
			want: "{url:https://node.example.com/[redacted],method:eth_call}",
		},
		{
			name: "scheme-less url with key in path",
			in:   "failed node.example.com/v2/SecretKey123",
			want: "failed node.example.com/[redacted]",
		},
		{
			name: "scheme-less url with key in query",
			in:   `Post "node.example.com/rpc?apikey=SecretKey123": connection refused`,
			want: `Post "node.example.com/[redacted]": connection refused`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, RedactSecrets(tt.in))
		})
	}
}

// The leak this fix exists for: Go masks only the userinfo password, so the key
// in the path survives into the error message.
func TestRedactSecrets_RealURLError(t *testing.T) {
	const secret = "AbC123SecretKey"
	raw := &url.Error{
		Op:  "Post",
		URL: "https://eth-mainnet.example.com/v2/" + secret,
		Err: errors.New("connection reset by peer"),
	}
	wrapped := fmt.Errorf("http request failed: %w", raw)

	require.Contains(t, wrapped.Error(), secret, "precondition: the raw error carries the key")
	assert.NotContains(t, RedactSecrets(wrapped.Error()), secret)
	assert.Contains(t, RedactSecrets(wrapped.Error()), "eth-mainnet.example.com")
}

func TestRedactSecretsErr_PreservesCause(t *testing.T) {
	sentinel := errors.New("sentinel")
	err := fmt.Errorf(`Post "https://node.example.com/v2/SecretKey123": %w`, sentinel)

	redacted := RedactSecretsErr(err)
	assert.NotContains(t, redacted.Error(), "SecretKey123")
	assert.True(t, errors.Is(redacted, sentinel), "errors.Is must still reach the cause")

	// No url means no allocation and no rewrap — the original error comes back.
	plain := errors.New("no url here")
	assert.Same(t, plain, RedactSecretsErr(plain))
	assert.Nil(t, RedactSecretsErr(nil))
}

// Redaction runs at both the log layer and the client-error boundary, so an
// already-redacted string passes through it a second time. It must be stable.
func TestRedactSecrets_Idempotent(t *testing.T) {
	for _, in := range []string{
		"https://node.example.com/v2/AbC123SecretKey",
		"https://node.example.com:9090/rpc?apikey=AbC123SecretKey",
		`Post "https://node.example.com/v2/AbC123SecretKey": connection reset`,
		`https://node.example.com/abci_query?path="/store/acc/key"&apikey=AbC123SecretKey`,
	} {
		once := RedactSecrets(in)
		assert.Equal(t, once, RedactSecrets(once), "second pass changed %q", once)
		assert.NotContains(t, RedactSecrets(once), "AbC123SecretKey")
	}
}

// The metrics fallback is fed either a node-url or an already-resolved provider
// identifier. Mangling the latter silently renames a Prometheus series, so the
// identifier cases matter as much as the url ones.
func TestRedactIfURL(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		// Not urls — must survive byte-for-byte. A provider address carries an "@",
		// which RedactURL would otherwise read as userinfo and strip.
		{"provider address", "provider@harvestGenProvider", "provider@harvestGenProvider"},
		{"cosmos bech32 address", "cosmos1abcdefghijklmnop", "cosmos1abcdefghijklmnop"},
		{"provider name", "eth-primary-1", "eth-primary-1"},
		{"host and port", "ep:8545", "ep:8545"},
		{"empty", "", ""},

		// Urls — redacted as usual.
		{"url with scheme", "http://ep:8545", "http://ep:8545"},
		{"url with key in path", "https://node.example.com/v2/AbC123SecretKey", "https://node.example.com/[redacted]"},
		{"scheme-less url with key", "node.example.com/v2/AbC123SecretKey", "node.example.com/[redacted]"},
		{"url with key in query", "https://node.example.com?apikey=AbC123SecretKey", "https://node.example.com/[redacted]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, RedactIfURL(tt.in))
		})
	}
}
