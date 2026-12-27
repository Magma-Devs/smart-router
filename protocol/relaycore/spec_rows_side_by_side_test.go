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
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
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
	rp := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, &RelayProcessorMetricsMock{ChainID: chainID, APIInterface: spectypes.APIInterfaceRest}, newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateful))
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

// The switch in the results manager (MAG-5609): at shadow the router's own rows name a node error; at
// reads a pinned source's spec row names a read's, the chain's own verdict included, which is what
// the logs, smartrouter_errors_total and relay_end report. An unpinned source's row never does.
func TestResultsManagerNamesANodeErrorByTheSpecRowWhereTheSwitchLetsIt(t *testing.T) {
	const chainID = "MAG5609RM"
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID, Imports: []string{"COSMOSSDK"}}, "COSMOSSDK": {Index: "COSMOSSDK"}})
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	previous := common.CurrentSpecRowsStage()
	t.Cleanup(func() { common.SetSpecRowsStage(previous) })
	row := &spectypes.ErrorRow{
		ID: "cosmossdk.balance_pruned", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
		Contains: "height is pruned", Error: "CHAIN_COSMOS_RM_PRUNED", Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned, Source: "s",
	}
	register := func(bundled bool) {
		common.RegisterChainErrorPolicy(chainID, common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{row}}, bundled))
	}
	fileNodeError := func(t *testing.T) *common.RouterError {
		t.Helper()
		rm := NewResultsManager(1, chainID)
		require.Error(t, rm.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
			Reply: &pairingtypes.RelayReply{Data: []byte(`{"code":3,"message":"height is pruned: lowest height is 900"}`)}, StatusCode: http.StatusBadRequest, IsNodeError: true, Finalized: true,
		}}, restProtocolMessage(t)))
		inst, ok := rm.(*ResultsManagerInst)
		require.True(t, ok)
		require.Len(t, inst.nodeResponseErrors.RelayErrors, 1)
		return inst.nodeResponseErrors.RelayErrors[0].RouterError
	}

	register(true)
	common.SetSpecRowsStage(common.SpecRowsStageShadow)
	main := fileNodeError(t)
	require.NotEqual(t, "CHAIN_COSMOS_RM_PRUNED", main.Name)

	common.SetSpecRowsStage(common.SpecRowsStageReads)
	acted := fileNodeError(t)
	require.Equal(t, "CHAIN_COSMOS_RM_PRUNED", acted.Name)
	require.True(t, acted.ChainOwn())
	require.True(t, acted.SubCategory.IsDataScope())

	register(false)
	require.Equal(t, main.Name, fileNodeError(t).Name, "an unpinned source's row never names it")
}
