package chainlib

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// TestHashCacheRequest_RequestedExtensions pins which cache entry a request with a router-extension
// header uses. An extension the parser kept for the caller has an entry of its own: a request can
// carry Extensions=["archive"] because the client asked for archive or because the router added it
// for an old block, and the first must not be served the second's entry. A name the parser dropped
// has none: the request is sent as one without the header, so it shares that entry (MAG-6687).
func TestHashCacheRequest_RequestedExtensions(t *testing.T) {
	const chainID = "ETH1"
	archive := []*spectypes.Extension{{Name: "archive"}}
	archiveAndTrace := []*spectypes.Extension{{Name: "trace"}, {Name: "archive"}}

	cases := []struct {
		name        string
		header      string
		taken       []*spectypes.Extension
		unavailable []string
		// want is what the key holds beside the request: "" for the entry of a request with no header.
		want string
	}{
		{name: "no header", want: ""},
		{name: "no header, archive added by the router", taken: archive, want: ""},
		{name: "archive, taken", header: "archive", taken: archive, want: "archive"},
		{name: "archive, offered by no node", header: "archive", unavailable: []string{"archive"}, want: "archive"},
		{name: "archive named twice", header: "archive,archive", taken: archive, want: "archive"},
		{name: "two extensions, in one order", header: "archive,trace", taken: archiveAndTrace, want: "archive,trace"},
		{name: "two extensions, in the other", header: "trace,archive", taken: archiveAndTrace, want: "archive,trace"},
		{name: "one taken, one offered by no node", header: "trace,archive", taken: archive, unavailable: []string{"trace"}, want: "archive,trace"},
		{name: "a name the parser dropped", header: "a1", want: ""},
		{name: "a dropped name beside a taken one", header: "a1,archive", taken: archive, want: "archive"},
		{name: "a dropped name on a request the router sent to archive", header: "a1", taken: archive, want: ""},
		{name: "archive in capitals, with spaces", header: " Archive , a1", taken: archive, want: "archive"},
		{name: "no extensions", header: " None", want: "none"},
		{name: "no extensions beside a taken one", header: "none,archive", taken: archive, want: "archive"},
		{name: "a header that names nothing", header: " , ", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relayData := &pairingtypes.RelayPrivateData{
				ConnectionType: "POST",
				Data:           []byte(`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x1224567",false],"id":1}`),
				RequestBlock:   19017063,
				ApiInterface:   spectypes.APIInterfaceJsonRPC,
				Salt:           []byte{1, 2, 3},
				Extensions:     common.GetExtensionNames(tc.taken),
			}
			var directives map[string]string
			if tc.header != "" {
				directives = map[string]string{common.EXTENSION_OVERRIDE_HEADER_NAME: tc.header}
			}
			message := NewProtocolMessage(&baseChainMessageContainer{extensions: tc.taken, unavailableExtensions: tc.unavailable}, directives, relayData, "dapp", "127.0.0.1")
			got, _, err := message.HashCacheRequest(chainID)
			require.NoError(t, err)

			want, _, err := hashCacheRequest(relayData, chainID, tc.want)
			require.NoError(t, err)
			require.Equal(t, want, got)

			withoutHeader, _, err := HashCacheRequest(relayData, chainID)
			require.NoError(t, err)
			require.Equal(t, tc.want == "", string(withoutHeader) == string(got), "shares the entry of the request with no header")
		})
	}
}
