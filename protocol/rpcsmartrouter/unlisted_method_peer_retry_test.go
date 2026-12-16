package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// TestUnlistedMethod_OnlyTheNodeRefusingTheMethodEndsIt_MAG5248: a request for a method the spec does
// not list ends on the first provider only when that node refuses the method (rulebook Part I,
// "Unknown methods": "Only a node's method refusal ends it, per interface: JSON-RPC and Tendermint
// -32601 and the 'not supported' rows"). The chapter files a refusal of the router, an unknown reply
// and a refused request as capability verdicts too, so that they are retried without blame; none of
// them says the method is not served, so each asks the peer, and the caller gets the peer's answer.
// Before this, the first provider's 402 or 403 page, a redirect, an unread error under a 200 or a bare
// 400 ended the request with that reply, where main asked the peer.
//
// The refusing upstream is the only primary and the serving one the backup, so every request is
// asked of the refuser first. Each case sends several requests, so a reply that changed how the next
// request is routed would show.
func TestUnlistedMethod_OnlyTheNodeRefusingTheMethodEndsIt_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)

	asksThePeer := []struct {
		name  string
		reply refusalReply
	}{
		// The 2b's six rows (round 3).
		{"402 page", refusalReply{http.StatusPaymentRequired, `payment required`}},
		{"403 page", refusalReply{http.StatusForbidden, `<html>forbidden</html>`}},
		{"403 with -32000", refusalReply{http.StatusForbidden, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"IP not allowed"}}`}},
		{"301", refusalReply{http.StatusMovedPermanently, ``}},
		{"200 with an unread -32000", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"zzz unexplained failure"}}`}},
		{"bare 400", refusalReply{http.StatusBadRequest, `bad`}},
		// A 401 is a refusal of the router as 402 and 403 are ("A C6 (401 / 402 / 403) on an unlisted
		// method is retried elsewhere like any C6 (main's stop also covers its 401 / 403 rows: that
		// changes)").
		{"401 with -32001", refusalReply{http.StatusUnauthorized, `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"invalid api key"}}`}},
		// -32600, -32700 and a bare 413 for a request the router parsed: C3, this node rejects what
		// another accepts (Part IV §1), not a refusal of the method.
		{"200 with -32600", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Invalid Request"}}`}},
		{"400 with -32700", refusalReply{http.StatusBadRequest, `{"jsonrpc":"2.0","id":1,"error":{"code":-32700,"message":"Parse error"}}`}},
		// Alchemy's -32600 for a method it does not serve. Main read it by a vendor row as "not
		// supported" and ended the request here; that row was removed (decided 12 Nov, section 3.3),
		// so it is a -32600 like any other, and every provider is asked.
		{"200 with Alchemy's -32600 Unsupported method", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Unsupported method: debug_customVendorThing on ETH_MAINNET"}}`}},
		{"bare 413", refusalReply{http.StatusRequestEntityTooLarge, `too large`}},
		// A 400, 409 or 422 whose body a row reads as the node's fault is the node's fault (C5), not
		// "a 4xx no row recognises" (round 5): retried like any fault. The sender used to add the
		// status's node-capability flag to the row's verdict, which ended the request here.
		{"400 with -32603", faultUnder(http.StatusBadRequest)},
		{"409 with -32603", faultUnder(http.StatusConflict)},
		{"422 with -32603", faultUnder(http.StatusUnprocessableEntity)},
		// Control: a fault was always retried.
		{"control: 500 with -32603", faultUnder(http.StatusInternalServerError)},
	}
	endsIt := []struct {
		name     string
		reply    refusalReply
		contains string
	}{
		{"control: -32601", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"the method does not exist/is not available"}}`}, "-32601"},
	}

	for _, iface := range []struct {
		chainID, apiInterface string
		// connectionType is what the interface's listener parses a JSON-RPC body with: the Tendermint
		// listener gives none.
		connectionType string
		unlisted       []byte
	}{
		{"ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, []byte(`{"jsonrpc":"2.0","method":"debug_customVendorThing","params":[],"id":1}`)},
		{"COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", []byte(`{"jsonrpc":"2.0","method":"not_a_method","params":[],"id":1}`)},
	} {
		t.Run(iface.apiInterface, func(t *testing.T) {
			noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, iface.chainID, iface.apiInterface, noop, nil, "../../", nil)
			if closeServer != nil {
				t.Cleanup(closeServer)
			}
			require.NoError(t, err)
			chainMessage, err := chainParser.ParseMsg("", iface.unlisted, iface.connectionType, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			require.NoError(t, err)
			require.True(t, chainlib.NewProtocolMessage(chainMessage, nil, nil, "", "").IsDefaultApi(),
				"the method must parse as one the spec does not list")
			send := func(server *RPCSmartRouterServer) (*common.RelayResult, error) {
				chainMessage, err := chainParser.ParseMsg("", iface.unlisted, iface.connectionType, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
				require.NoError(t, err)
				relayData := relayprotocol.NewRelayData(ctx, iface.connectionType, "", iface.unlisted, 0, spectypes.LATEST_BLOCK, iface.apiInterface,
					chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
				callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				return server.SendParsedRelay(callCtx, nil, chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4"))
			}
			newServer := func(refuser refusalReply) (*[2]int64, *RPCSmartRouterServer) {
				hits, server, _ := newRefusalTestServerForChain(t, iface.chainID, chainParser, logs, refuser, refusalReply{http.StatusOK, refusalPeerAnswer})
				// The relay processor reads the interface from the listener's endpoint.
				server.listenEndpoint.ApiInterface = iface.apiInterface
				return hits, server
			}

			for _, tc := range asksThePeer {
				t.Run(tc.name, func(t *testing.T) {
					hits, server := newServer(tc.reply)
					for i := 0; i < 3; i++ {
						before := loadRefusalHits(hits)
						result, sendErr := send(server)
						after := loadRefusalHits(hits)
						require.Equal(t, [2]int64{1, 1}, [2]int64{after[0] - before[0], after[1] - before[1]},
							"the first provider's reply does not refuse the method, so the peer is asked")
						require.NoError(t, sendErr)
						require.NotNil(t, result)
						require.NotNil(t, result.Reply)
						require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the caller gets the peer's answer")
					}
				})
			}
			for _, tc := range endsIt {
				t.Run(tc.name, func(t *testing.T) {
					hits, server := newServer(tc.reply)
					for i := 0; i < 3; i++ {
						before := loadRefusalHits(hits)
						result, sendErr := send(server)
						after := loadRefusalHits(hits)
						require.Equal(t, [2]int64{1, 0}, [2]int64{after[0] - before[0], after[1] - before[1]},
							"the node refusing the method ends the request on the first provider")
						require.NoError(t, sendErr)
						require.NotNil(t, result)
						require.NotNil(t, result.Reply)
						require.Contains(t, string(result.Reply.Data), tc.contains, "the caller gets the node's refusal")
						require.Empty(t, refusalReplyHeader(result, common.RETRY_COUNT_HEADER_NAME), "no retry")
					}
				})
			}
		})
	}
}
