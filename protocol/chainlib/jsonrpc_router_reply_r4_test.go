package chainlib

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/common"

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

// MAG-5247: /favicon.ico in any method but GET and HEAD gets the router's own 405 on both JSON-RPC
// listeners, as on REST: Allow: GET, HEAD (the favicon route's methods), REQUEST_REFUSED and
// Router-Guid in a JSON-RPC error object. The favicon route answered it with a bare 405, an empty
// body and no Router-Guid, against the table's "every row carries Router-Guid" (2b r3 on #955). A
// POST there is no JSON-RPC request either: nothing is relayed. GET is still the favicon route's.
func TestJSONRPCRouterReplies_FaviconInAnotherMethodIsTheRouters405(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const request = `{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}`
	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
		relay := &recordingRelaySender{send: answeringWith(nil, nil)}
		addr := serveGoldenListener(t, ctx, apiInterface, relay)
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
			t.Run(apiInterface+"/"+method, func(t *testing.T) {
				req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+"/favicon.ico", strings.NewReader(request))
				require.NoError(t, err)
				req.Header.Set("Content-Type", "application/json")
				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())

				require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode, "%s", body)
				require.Equal(t, "GET, HEAD", resp.Header.Get(fiber.HeaderAllow))
				require.NotEmpty(t, resp.Header.Get(common.GUID_HEADER_NAME))
				requireJSONRPCRouterRefusal(t, resp.Header, body, method)
				require.NotEmpty(t, gjson.GetBytes(body, "error.message").String())
				require.Empty(t, relay.sends(), "nothing is relayed")
			})
		}
		t.Run(apiInterface+"/GET", func(t *testing.T) {
			resp, err := http.Get("http://" + addr + "/favicon.ico")
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Less(t, resp.StatusCode, 300, "GET is still the favicon route's")
			require.Empty(t, relay.sends())
		})
	}
}
