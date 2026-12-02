package relaycore

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The results manager reads a node error through the chain's policy (MAG-5606): its record through
// the chain's shapes, and its spec rows counted beside the family rows, the verdict unchanged.
func TestResultsManagerReadsANodeErrorThroughTheChainsPolicy(t *testing.T) {
	const chainID = "MAG5606RM"
	var seen []common.SpecRowsComparison
	common.SetSpecRowsCallback(func(comparison common.SpecRowsComparison) { seen = append(seen, comparison) })
	t.Cleanup(func() { common.SetSpecRowsCallback(nil); common.RegisterChainErrorPolicy(chainID, nil) })
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID, Imports: []string{"COSMOSSDK"}}, "COSMOSSDK": {Index: "COSMOSSDK"}})
	const broadcast = "POST /cosmos/tx/v1beta1/txs"
	common.RegisterChainErrorPolicy(chainID, common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		Shapes: []*spectypes.ErrorShape{{
			ID: "cosmossdk.broadcast", Interface: spectypes.APIInterfaceRest, Methods: []string{broadcast},
			When: &spectypes.ShapeWhen{At: "/tx_response/code", Not: json.RawMessage(`0`)},
			Code: "/tx_response/code", Space: "/tx_response/codespace", Message: "/tx_response/raw_log", Source: "s",
		}},
		Rows: []*spectypes.ErrorRow{{
			ID: "cosmossdk.insufficient_funds", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
			Code: json.RawMessage(`"sdk/5"`), Error: "CHAIN_COSMOS_RM_FUNDS", Class: spectypes.ErrorClassC2, Source: "s",
		}},
	}, false))

	ctx := context.Background()
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("/cosmos/tx/v1beta1/txs", []byte("data"), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
	usedProviders := routersession.NewUsedProviders(nil)
	rp := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, chainGetter(chainID), newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateful))
	require.NoError(t, usedProviders.TryLockSelection(ctx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"gateway@test": &routersession.SessionInfo{}, "node@test": &routersession.SessionInfo{}}, nil)

	refused := `{"tx_response":{"height":"0","code":5,"codespace":"sdk","raw_log":"insufficient funds: 1uatom is smaller than 2uatom","txhash":"ABC"}}`
	sendRestReply(rp, "gateway@test", 0, http.StatusOK, refused)
	sendRestReply(rp, "node@test", 0, http.StatusOK, refused)
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_ = rp.WaitForResults(waitCtx)

	_, nodeErrors, _ := rp.GetResultsData()
	require.NotEmpty(t, nodeErrors)
	record := nodeErrors[0].ErrorRecords[0]
	require.Equal(t, "sdk/5", record.CodeText(), "the chain's shape put its code on the record")
	require.Equal(t, "insufficient funds: 1uatom is smaller than 2uatom", record.Text)
	require.True(t, record.InSuccess)

	require.NotEmpty(t, seen, "the side by side ran")
	require.Equal(t, "cosmossdk.insufficient_funds", seen[0].Row.ID)
	require.Equal(t, common.SpecRowsScopeWrite, seen[0].Scope)
	require.Equal(t, chainID, seen[0].ChainID)
}
