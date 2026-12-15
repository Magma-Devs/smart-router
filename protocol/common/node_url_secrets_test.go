package common

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"testing"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// MAG-4863: every place a node-url config carries a secret, and the form it is registered in.
func TestNodeUrlSecretValues(t *testing.T) {
	cases := []struct {
		name                      string
		nodeUrl                   NodeUrl
		wantCredentials, wantCand []string
		notCredentials            []string
	}{
		{
			name:     "a key in the path",
			nodeUrl:  NodeUrl{Url: "https://eth-mainnet.example.com/v2/KEY123SECRET"},
			wantCand: []string{"v2", "KEY123SECRET"},
		},
		{
			name:     "a key in the query, after a ;",
			nodeUrl:  NodeUrl{Url: "https://eth.example.com/rpc?a=1;apikey=KEY123SECRET"},
			wantCand: []string{"rpc", "1", "KEY123SECRET"},
		},
		{
			name:     "a percent-encoded query value is registered unescaped",
			nodeUrl:  NodeUrl{Url: "https://eth.example.com/?apikey=KEY%2B123%2FSECRET"},
			wantCand: []string{"KEY+123/SECRET"},
		},
		{
			name:            "a password",
			nodeUrl:         NodeUrl{Url: "https://user:KEY123SECRET@eth.example.com/"},
			wantCredentials: []string{"KEY123SECRET", "user:KEY123SECRET"},
			wantCand:        []string{"user"},
		},
		{
			name:            "a password the url escapes: the pair as given and as the url writes it",
			nodeUrl:         NodeUrl{Url: "https://user:KEY%40123SECRET@eth.example.com/"},
			wantCredentials: []string{"KEY@123SECRET", "user:KEY@123SECRET", "user:KEY%40123SECRET"},
			wantCand:        []string{"user"},
		},
		{
			name:            "a key standing alone as the user, and the pair net/http sends for it",
			nodeUrl:         NodeUrl{Url: "wss://KEY123SECRET@eth.example.com/ws"},
			wantCredentials: []string{"KEY123SECRET", "KEY123SECRET:"},
			wantCand:        []string{"ws"},
		},
		{
			name:            "a key alone the url escapes: as given, its pair, and as the url writes it",
			nodeUrl:         NodeUrl{Url: "wss://KEY*123SECRET@eth.example.com/ws"},
			wantCredentials: []string{"KEY*123SECRET", "KEY*123SECRET:", "KEY%2A123SECRET"},
			wantCand:        []string{"ws"},
		},
		{
			name:           "a user alone too short to count adds no pair and no escaped form",
			nodeUrl:        NodeUrl{Url: "wss://SH*RT77@eth.example.com/ws"},
			notCredentials: []string{"SH*RT77:", "SH%2ART77"},
		},
		{
			name:     "a scheme-less address with a dotless host",
			nodeUrl:  NodeUrl{Url: "node-host/v2/KEY123SECRET"},
			wantCand: []string{"v2", "KEY123SECRET"},
		},
		{
			name: "auth-query and auth-headers",
			nodeUrl: NodeUrl{Url: "https://eth.example.com", AuthConfig: AuthConfig{
				AuthQuery:   "apikey=QUERY123SECRET;other=x",
				AuthHeaders: map[string]string{"Authorization": "Bearer TOKEN123SECRET"},
			}},
			wantCredentials: []string{"QUERY123SECRET", "x", "Bearer TOKEN123SECRET", "Bearer", "TOKEN123SECRET"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			credentials, candidates := tc.nodeUrl.SecretValues()
			for _, want := range tc.wantCredentials {
				require.Contains(t, credentials, want)
			}
			for _, want := range tc.wantCand {
				require.Contains(t, candidates, want)
			}
			for _, not := range tc.notCredentials {
				require.NotContains(t, credentials, not)
			}
		})
	}
}

// A nil node-url, or one with no url, holds nothing to register.
func TestNodeUrlSecretValues_Empty(t *testing.T) {
	var none *NodeUrl
	credentials, candidates := none.SecretValues()
	require.Empty(t, credentials)
	require.Empty(t, candidates)
	credentials, candidates = (&NodeUrl{}).SecretValues()
	require.Empty(t, credentials)
	require.Empty(t, candidates)
}

// A url's user and password reach the node as the request's Basic credential, base64-encoded. A
// node that writes that credential back, or the password's own base64 form, gets it withheld.
func TestNodeUrlRegisterSecrets_TheBasicCredentialIsWithheld(t *testing.T) {
	// The registry is the process's own; these values appear in no other test of this package.
	nodeUrl := NodeUrl{Url: "https://node-user:BASIC789PASSWORD@eth.example.com/"}
	nodeUrl.RegisterSecrets()

	request, err := http.NewRequest(http.MethodPost, "https://eth.example.com/", nil)
	require.NoError(t, err)
	request.SetBasicAuth("node-user", "BASIC789PASSWORD")
	basic := request.Header.Get("Authorization")
	require.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("node-user:BASIC789PASSWORD")), basic)

	for _, echoed := range []string{
		"request carried Authorization: " + basic,
		"password " + base64.StdEncoding.EncodeToString([]byte("BASIC789PASSWORD")) + " refused",
	} {
		out := utils.RedactSecrets(echoed)
		require.Contains(t, out, utils.RedactedMark, echoed)
		require.NotContains(t, out, base64.StdEncoding.EncodeToString([]byte("node-user:BASIC789PASSWORD")), echoed)
		require.NotContains(t, out, base64.StdEncoding.EncodeToString([]byte("BASIC789PASSWORD")), echoed)
	}
}

// A key that stands alone as a url's user reaches the node as a Basic credential too: net/http's
// client joins it to an empty password ("<key>:") and the WebSocket client encodes the user as the
// url writes it. Each is withheld as the client builds it.
func TestNodeUrlRegisterSecrets_TheBasicCredentialOfAUserAloneIsWithheld(t *testing.T) {
	// The registry is the process's own; these values appear in no other test of this package.
	for _, c := range []struct{ name, url, sent string }{
		{
			name: "net/http's credential", url: "https://USERONLY123KEY45@eth.example.com/",
			sent: base64.StdEncoding.EncodeToString([]byte("USERONLY123KEY45:")),
		},
		{
			name: "the WebSocket client's credential, the user escaped", url: "wss://USER(ONLY)789KEY@eth.example.com/ws",
			sent: base64.StdEncoding.EncodeToString([]byte("USER%28ONLY%29789KEY")),
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			nodeUrl := NodeUrl{Url: c.url}
			nodeUrl.RegisterSecrets()
			echoed := "request carried Authorization: Basic " + c.sent
			require.Equal(t, "request carried Authorization: Basic "+utils.RedactedMark, utils.RedactSecrets(echoed))
		})
	}
	// What the two clients send, as they build it.
	request, err := http.NewRequest(http.MethodPost, "https://eth.example.com/", nil)
	require.NoError(t, err)
	request.SetBasicAuth("USERONLY123KEY45", "")
	require.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("USERONLY123KEY45:")), request.Header.Get("Authorization"), "setup: net/http's pair")
	parsed, err := url.Parse("wss://USER(ONLY)789KEY@eth.example.com/ws")
	require.NoError(t, err)
	require.Equal(t, "USER%28ONLY%29789KEY", parsed.User.String(), "setup: the user as wsClientHeaders encodes it")
}
