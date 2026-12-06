package relaycore

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// A node's error reply is counted with the source the relay processor's ctx carries: the router's
// own crafted relays tag theirs boot or probe (MAG-5598). NewResultsManager, for a client's relay,
// counts as a client's. A protocol error is not counted here at all: its sender counted the
// attempt (MAG-6003).
func TestResultsManagerCountsTheRelaysSource(t *testing.T) {
	var sources []common.ErrorSource
	common.SetErrorMetricsCallback(func(_ uint32, _, _ string, _ bool, _, _ string, source common.ErrorSource) {
		sources = append(sources, source)
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })

	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMessage, err := chainParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`),
		http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, nil, "dapp", "127.0.0.1")
	nodeError := func() *RelayResponse {
		return &RelayResponse{RelayResult: common.RelayResult{
			Reply:      &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"node is down"}}`)},
			StatusCode: http.StatusOK, IsNodeError: true, Finalized: true,
		}}
	}

	probe := newResultsManager(1, "ETH1", common.ErrorSourceOf(common.WithErrorSource(context.Background(), common.ErrorSourceProbe)), false)
	require.Error(t, probe.SetResponse(nodeError(), protocolMessage))
	require.Error(t, NewResultsManager(2, "ETH1").SetResponse(nodeError(), protocolMessage))
	require.Equal(t, []common.ErrorSource{common.ErrorSourceProbe, common.ErrorSourceClient}, sources)

	require.NoError(t, NewResultsManager(3, "ETH1").SetResponse(&RelayResponse{Err: errors.New("connection refused")}, nil))
	require.Equal(t, []common.ErrorSource{common.ErrorSourceProbe, common.ErrorSourceClient}, sources, "a protocol error counts nothing here")
}
