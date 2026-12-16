package rpcsmartrouter

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// faultUnder is a JSON-RPC internal error, -32603, under HTTP status: a body a row reads as the
// node's fault (C5).
func faultUnder(status int) refusalReply {
	return refusalReply{status, `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`}
}

// TestRead_AFaultBodyUnderA4xxIsScoredAsAFault_MAG5248: a 400, 409 or 422 whose body a row reads as
// the node's fault (-32603) is the node's fault, as under any other status: "when the body is a
// well-formed error of the interface, its code and message decide, through a row of the table,
// whatever the HTTP status" (rulebook Part I, "Which decides the class"); only "a 4xx no row
// recognises" is C3. The provider first answers a read, then answers two with the fault, the second
// while a rate-limit pause runs on it. Each fault must lower its availability and add a consecutive
// error, and neither may end the pause ("a fault on a relay [...] clear[s] nothing", Part I glossary,
// Hold-off). Until MAG-5248 round 5 the sender's status pass added the status's node-capability flag
// to the row's verdict, so the availability gate excused the reply as an answer: availability stayed
// up, the consecutive errors were cleared, and the pause ended.
//
// Controls: a bare 400 is C3 and a 403 with the same body is a refusal (C6), decided by its status;
// neither is scored, and only the C3 ends the pause. Each read is served by the peer.
func TestRead_AFaultBodyUnderA4xxIsScoredAsAFault_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	answer := refusalReply{http.StatusOK, refusalPeerAnswer}

	for _, iface := range []struct {
		chainID, apiInterface string
		// connectionType is what the interface's listener parses a JSON-RPC body with: the Tendermint
		// listener gives none.
		connectionType string
		listed         []byte
	}{
		{"ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, []byte(refusalTestRequest)},
		{"COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", []byte(`{"jsonrpc":"2.0","method":"abci_info","params":[],"id":1}`)},
	} {
		t.Run(iface.apiInterface, func(t *testing.T) {
			noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, iface.chainID, iface.apiInterface, noop, nil, "../../", nil)
			if closeServer != nil {
				t.Cleanup(closeServer)
			}
			require.NoError(t, err)
			send := func(server *RPCSmartRouterServer) {
				t.Helper()
				chainMessage, err := chainParser.ParseMsg("", iface.listed, iface.connectionType, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
				require.NoError(t, err)
				protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil,
					relayprotocol.NewRelayData(ctx, iface.connectionType, "", iface.listed, 0, spectypes.LATEST_BLOCK, iface.apiInterface,
						chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions())),
					"dapp", "1.2.3.4")
				require.False(t, protocolMessage.IsDefaultApi(), "the method must be one the spec lists")
				callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				result, sendErr := server.SendParsedRelay(callCtx, nil, protocolMessage)
				require.NoError(t, sendErr)
				require.NotNil(t, result)
				require.NotNil(t, result.Reply)
				require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is served")
			}

			for _, tc := range []struct {
				name        string
				reply       refusalReply
				scored      bool
				clearsPause bool
			}{
				{"400 with -32603", faultUnder(http.StatusBadRequest), true, false},
				{"409 with -32603", faultUnder(http.StatusConflict), true, false},
				{"422 with -32603", faultUnder(http.StatusUnprocessableEntity), true, false},
				{"control: a bare 400 (C3)", refusalReply{http.StatusBadRequest, `bad`}, false, true},
				{"control: 403 with -32603 (C6)", faultUnder(http.StatusForbidden), false, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					registry := withFreshRelayHoldoff(t)
					var pauseNow atomic.Bool
					var repliesSent atomic.Int64
					refuserKey := holdoff.ProviderKey(iface.chainID, iface.apiInterface, "refuser")
					server, refuser, optimizer := newFirstThenReplyTestServer(t, iface.chainID, iface.apiInterface, chainParser, logs, answer, tc.reply, answer,
						func(url string) {
							repliesSent.Add(1)
							if pauseNow.Load() {
								registry.RecordRateLimit(refuserKey, url, time.Minute)
							}
						})
					require.Equal(t, refuserKey, server.holdoffProviderKey("refuser"), "the pause is the one the release reads")
					refuserURL := refuser.Endpoints[0].NetworkAddress

					// The answer: the provider's baseline.
					send(server)
					afterAnswer := settledReport(t, optimizer, "refuser")
					require.Equal(t, 0, consecutiveErrors(refuser))

					send(server)
					afterFirst := settledReport(t, optimizer, "refuser")

					pauseNow.Store(true)
					send(server)
					afterSecond := settledReport(t, optimizer, "refuser")
					require.Equal(t, int64(2), repliesSent.Load(), "the provider is asked each read, and sends the reply under test twice")

					if tc.scored {
						require.Less(t, afterFirst.availability, afterAnswer.availability, "the first fault must lower the provider's availability")
						require.Less(t, afterSecond.availability, afterFirst.availability, "the second fault must lower the provider's availability")
						require.Equal(t, 2, consecutiveErrors(refuser), "each fault is a consecutive error")
					} else {
						require.Equal(t, afterAnswer.availability, afterSecond.availability, "an unscored reply moved the provider's availability")
						require.Equal(t, 0, consecutiveErrors(refuser), "an unscored reply added a consecutive error")
					}
					require.Equal(t, !tc.clearsPause, registry.HeldOff(refuserKey, refuserURL), "whether the reply ended the pause")
				})
			}
		})
	}
}
