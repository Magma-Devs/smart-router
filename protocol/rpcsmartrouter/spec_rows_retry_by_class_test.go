package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// PRD §8.2 "Retry by class" end to end through relayInnerDirect (MAG-5609), with two providers: a
// caller's mistake inside a JSON-RPC 5xx ends the read also when a spec row names it, once the switch
// lets the row act. At shadow the family row decides: bitcoind's -8 is a parameter this node can't
// serve, and the read fails over to the peer. At reads the bundled row names it the caller's mistake:
// the peer is not asked, and the client gets the node's reply.
func TestA5xxCallersMistakeASpecRowNamesEndsTheReadThroughTheRelay(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "BTC", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	const chainID = "MAG5609RETRYE2E"
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID, Imports: []string{"BTC"}}, "BTC": {Index: "BTC"}})
	row := &spectypes.ErrorRow{
		ID: "bitcoin.invalid_parameter", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage(`-8`), Error: "USER_INVALID_PARAMS", Source: "s",
	}
	policy := common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{row}}, true)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy(chainID, policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	previous := common.CurrentSpecRowsStage()
	t.Cleanup(func() { common.SetSpecRowsStage(previous) })

	mistake := refusalReply{http.StatusServiceUnavailable, `{"result":null,"error":{"code":-8,"message":"Invalid parameter, unknown verbosity"},"id":1}`}
	peer := refusalReply{http.StatusOK, `{"result":"0000000000000000000000000000000000000000000000000000000000000001","error":null,"id":1}`}
	request := []byte(`{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[1]}`)

	common.SetSpecRowsStage(common.SpecRowsStageShadow)
	hits, server, _ := newRefusalTestServerForChain(t, chainID, chainParser, logs, mistake, peer)
	result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
	require.NoError(t, sendErr, "shadow: the family row decides, and the read fails over")
	require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
	require.Contains(t, string(result.GetReply().GetData()), "0000000000000000000000000000000000000000000000000000000000000001")

	common.SetSpecRowsStage(common.SpecRowsStageReads)
	hits, server, _ = newRefusalTestServerForChain(t, chainID, chainParser, logs, mistake, peer)
	result, sendErr = sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
	require.Error(t, sendErr, "reads: the spec row's caller's mistake ends the read")
	require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "the peer is not asked the same mistake")
	require.NotNil(t, result.GetClientFacing(), "the client gets the node's reply")
	require.Equal(t, mistake.status, result.GetClientFacing().UpstreamStatus)
	require.JSONEq(t, mistake.body, string(result.GetClientFacing().UpstreamBody))
}
