package chainlib

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5247: a Tendermint RPC GET whose path the router cannot read (an invalid percent-escape) is the
// caller's request, refused before any provider is asked: 400 REQUEST_REFUSED under id -1, as REST
// refuses one, and relay_end's status (JSONRPCFailedRelayStatus) is the same 400. The parser's bare
// *url.Error used to read as a provider's transport failure, answered 502 NO_PROVIDER_ANSWER.
func TestJSONRPCRouterReplies_ATendermintGETWithAnUnreadablePathIsRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	parser, err := NewTendermintRpcChainParser()
	require.NoError(t, err)
	relay := &recordingRelaySender{send: parsingWith(parser)}
	addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceTendermintRPC, relay)

	for _, path := range []string{"/block%zz?height=5", "/bl%2ock"} {
		t.Run(path, func(t *testing.T) {
			resp, body := sendRawHeaders(t, addr, fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", path, addr))
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
			require.Equal(t, "The request path cannot be read.", requireJSONRPCRouterReply(t, resp.Header, body, "-1", RouterReplyRequestRefused))
		})
	}

	_, parseErr := parser.ParseMsg("block%zz?height=5", nil, "", nil, extensionslib.ExtensionInfo{})
	require.ErrorIs(t, parseErr, ErrRESTRequestPathUnreadable)
	require.Equal(t, http.StatusBadRequest, JSONRPCFailedRelayStatus(nil, parseErr), "relay_end records the status the client got")
}
