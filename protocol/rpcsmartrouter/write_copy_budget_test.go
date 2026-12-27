package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-4067: a write goes to every provider at once. When every node that answered refused it and
// one stayed silent, the caller waited the whole processing budget (180s) for "transaction status
// unclear". Each copy of a write now has a budget of its own (common.WriteCopyBudget), so the
// silent copy ends the write, and the verdict is still "unclear", never the refusal.
//
// These tests keep the production processing budget and shorten two things so they run in
// seconds: the chain's block time, so a write's attempt window (twice the block time for a hanging
// call) is about a second, and the copy budget's floor.

const writeCopyTestBudget = 2 * time.Second

// writeCopyScene sets spec on chainParser with a 100ms block time and shortens the copy budget's
// floor to writeCopyTestBudget for the rest of the test.
func writeCopyScene(t *testing.T, chainParser chainlib.ChainParser, spec spectypes.Spec) {
	t.Helper()
	rand.InitRandomSeed()
	spec.AverageBlockTime = 100
	chainParser.SetSpec(spec)
	t.Cleanup(common.SwapWriteCopyFloorForTest(writeCopyTestBudget))
}

// bundledSpec reads chainID from the router's bundled specs, as the relay_end parsers do.
func bundledSpec(t *testing.T, chainID string) spectypes.Spec {
	t.Helper()
	spec, err := keeper.GetSpecFromLocalDirs([]string{"../../specs"}, chainID)
	require.NoError(t, err)
	return spec
}

// requireWriteClocks pins the scene: the write's window is under the copy budget's floor, and its
// processing budget is the production one, far beyond it. Without this a passing test could be
// measuring a short processing budget instead of the copy budget.
func requireWriteClocks(t *testing.T, server *RPCSmartRouterServer, chainParser chainlib.ChainParser, url, body string) {
	t.Helper()
	chainMessage, err := chainParser.ParseMsg(url, []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.EqualValues(t, common.CONSISTENCY_SELECT_ALL_PROVIDERS, chainlib.GetStateful(chainMessage), "the request must be a write")
	budget, window := server.GetProcessingTimeout(chainMessage)
	require.Less(t, window, writeCopyTestBudget)
	require.GreaterOrEqual(t, budget, 6*common.DefaultTimeout)
}

// sendTimedWrite sends a write with a caller deadline far beyond every budget here, so only the
// router's own clocks can end it, and returns how long the router took.
func sendTimedWrite(t *testing.T, server *RPCSmartRouterServer, name, url, body string) (*common.RelayResult, time.Duration, error) {
	t.Helper()
	start := time.Now()
	result, err := sendRelayEnd(t, server, relayEndCaseGUID(name), time.Minute, url, body)
	return result, time.Since(start), err
}

// requireEndedByCopyBudget: the write ended when the silent copy's budget did, not before and not
// at the processing budget.
func requireEndedByCopyBudget(t *testing.T, elapsed time.Duration) {
	t.Helper()
	require.GreaterOrEqual(t, elapsed, writeCopyTestBudget, "nothing may end the write before the silent copy's budget")
	require.Less(t, elapsed, writeCopyTestBudget+5*time.Second, "the silent copy's budget ends the write, not the processing budget")
}

func ethWriteScene(t *testing.T, nodes ...relayEndNode) *RPCSmartRouterServer {
	t.Helper()
	eth := ethJsonRPCParser(t)
	writeCopyScene(t, eth, bundledSpec(t, "ETH1"))
	server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, nodes, nil)
	requireWriteClocks(t, server, eth, "", relayEndWrite)
	return server
}

// One node refuses the write and another never answers.
func TestWriteCopyBudget_RefusedAndSilent(t *testing.T) {
	server := ethWriteScene(t,
		relayEndNode{"node-a", relayEndReply(200, relayEndNonceLow, 0)},
		relayEndNode{"node-b", relayEndSilent},
	)
	_, elapsed, err := sendTimedWrite(t, server, "write_copy_refused_and_silent", "", relayEndWrite)
	require.ErrorIs(t, err, errUnclearWriteNodeSilent, "the silent node may hold the transaction, so the refusal is not the answer")
	requireEndedByCopyBudget(t, elapsed)
}

// One node refuses and the other accepts after the write's window but inside its copy's budget:
// the caller gets the acceptance. The floor is what keeps that copy alive: cut at the window, it
// would have been reported unclear.
func TestWriteCopyBudget_RefusedThenAcceptedAfterTheWindow(t *testing.T) {
	eth := ethJsonRPCParser(t)
	writeCopyScene(t, eth, bundledSpec(t, "ETH1"))
	chainMessage, err := eth.ParseMsg("", []byte(relayEndWrite), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	_, window := (&RPCSmartRouterServer{chainParser: eth}).GetProcessingTimeout(chainMessage)
	// The node answers a fixed margin before the copy budget ends, whatever the window, so a loaded
	// -race runner always has that long to carry the acceptance back.
	const lateMargin = 500 * time.Millisecond
	late := writeCopyTestBudget - lateMargin
	require.Less(t, window, late, "premise: the acceptance comes after the window and %s before the copy budget", lateMargin)

	server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, []relayEndNode{
		{"node-a", relayEndReply(200, relayEndNonceLow, 0)},
		{"node-b", relayEndReply(200, relayEndTxHash, late)},
	}, nil)
	result, elapsed, err := sendTimedWrite(t, server, "write_copy_accepted_after_the_window", "", relayEndWrite)
	require.NoError(t, err)
	require.Contains(t, string(result.Reply.Data), "0x5c504ed4")
	require.GreaterOrEqual(t, elapsed, window, "the acceptance came after the window")
}

// One node refuses and the other would accept after its copy's budget: the caller is told
// unclear, never the refusal. This is the cost of the budget, and the recoverable direction.
func TestWriteCopyBudget_RefusedThenAcceptedTooLate(t *testing.T) {
	server := ethWriteScene(t,
		relayEndNode{"node-a", relayEndReply(200, relayEndNonceLow, 0)},
		relayEndNode{"node-b", relayEndReply(200, relayEndTxHash, 3*writeCopyTestBudget)},
	)
	_, elapsed, err := sendTimedWrite(t, server, "write_copy_accepted_too_late", "", relayEndWrite)
	require.ErrorIs(t, err, errUnclearWriteNodeSilent)
	requireEndedByCopyBudget(t, elapsed)
}

// No node answers: the write is unclear once its copies' budget ends.
func TestWriteCopyBudget_AllSilent(t *testing.T) {
	server := ethWriteScene(t,
		relayEndNode{"node-a", relayEndSilent},
		relayEndNode{"node-b", relayEndSilent},
	)
	_, elapsed, err := sendTimedWrite(t, server, "write_copy_all_silent", "", relayEndWrite)
	require.ErrorIs(t, err, errUnknownWriteOutcome)
	requireEndedByCopyBudget(t, elapsed)
}

// The XRPL shape from MAG-4033: a refusal sent as HTTP 200 (tefPAST_SEQ) beside a node that hangs.
func TestWriteCopyBudget_XRPLPastSeqAndSilent(t *testing.T) {
	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	writeCopyScene(t, chainParser, fixture.CreateMockXRPLSpec("XRPT"))
	server, _ := newRelayEndServerWithBackups(t, "XRPT", spectypes.APIInterfaceJsonRPC, chainParser, []relayEndNode{
		{"node-a", relayEndReply(200, xrplPastSeq, 0)},
		{"node-b", relayEndSilent},
	}, nil)
	requireWriteClocks(t, server, chainParser, "", xrplSubmitRequest)
	_, elapsed, err := sendTimedWrite(t, server, "write_copy_xrpl_past_seq", "", xrplSubmitRequest)
	require.ErrorIs(t, err, errUnclearWriteNodeSilent, "tefPAST_SEQ beside a silent node must not be the answer")
	requireEndedByCopyBudget(t, elapsed)
}

// The same on a REST write, which takes the REST sender.
func TestWriteCopyBudget_RestWrite(t *testing.T) {
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceRest, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	writeCopyScene(t, chainParser, bundledSpec(t, "COSMOSHUB"))
	const (
		url     = "/cosmos/tx/v1beta1/txs"
		body    = `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`
		refusal = `{"tx_response":{"txhash":"5C504ED4","code":32,"codespace":"sdk","raw_log":"account sequence mismatch, expected 7, got 6"}}`
	)
	server, _ := newRelayEndServerWithBackups(t, "COSMOSHUB", spectypes.APIInterfaceRest, chainParser, []relayEndNode{
		{"node-a", relayEndReply(200, refusal, 0)},
		{"node-b", relayEndSilent},
	}, nil)
	requireWriteClocks(t, server, chainParser, url, body)
	_, elapsed, err := sendTimedWrite(t, server, "write_copy_rest", url, body)
	require.ErrorIs(t, err, errUnclearWriteNodeSilent)
	requireEndedByCopyBudget(t, elapsed)
}

// The silent node is blamed for each copy its budget cut, as a hang (the router's own deadline,
// not a cancellation, which would read as the client's doing), so hang detection takes its endpoint
// out of rotation as unreachable. The next write then sends it no copy, since node-a is in rotation
// (MAG-6080): node-a's refusal is the answer, at once, rather than an unclear outcome when the silent
// copy's budget runs out.
func TestWriteCopyBudget_SilentNodeIsBlamed(t *testing.T) {
	benchAfter(t, 2)

	server := ethWriteScene(t,
		relayEndNode{"node-a", relayEndReply(200, relayEndNonceLow, 0)},
		relayEndNode{"node-b", relayEndSilent},
	)
	silentEndpoint := func() *routersession.Endpoint {
		for _, e := range server.sessionManager.GetAllDirectRPCEndpoints() {
			if e.ProviderAddress == "node-b" {
				return e.Endpoint
			}
		}
		t.Fatal("node-b has no endpoint")
		return nil
	}

	for i, name := range []string{"write_copy_blamed_1", "write_copy_blamed_2"} {
		require.True(t, silentEndpoint().IsEnabled(), "premise: in rotation before write %d", i+1)
		_, _, err := sendTimedWrite(t, server, name, "", relayEndWrite)
		require.ErrorIs(t, err, errUnclearWriteNodeSilent, "write %d", i+1)
	}
	require.False(t, silentEndpoint().IsEnabled(), "two cut copies in a row take the silent node out of rotation")
	require.Equal(t, routersession.EndpointDisableUnreachable, silentEndpoint().HealthSnapshot().DisableReason,
		"a cut copy is a node that did not answer: unreachable")

	result, elapsed, err := sendTimedWrite(t, server, "write_copy_blamed_3", "", relayEndWrite)
	require.NoError(t, err, "node-a's refusal is the answer: no copy went to the switched-off node")
	require.NotNil(t, result)
	require.Contains(t, string(result.GetReply().GetData()), "nonce too low", "node-a's refusal, as the node sent it")
	require.Less(t, elapsed, writeCopyTestBudget, "nothing waits on the switched-off node")
	require.False(t, silentEndpoint().IsEnabled(), "its endpoint was not lent, and stays out")
}

// The window a copy's budget starts from is the one the state machine runs on: GetProcessingTimeout
// widens Sui's gRPC ExecuteTransaction to 80s, so its copies keep 80s rather than the floor. The
// send path's own window, which scores the session's latency and bounds the gRPC reflection
// pre-check, stays chainlib.GetRelayTimeout's. A write with a short window gets the floor; a read
// keeps the processing budget.
func TestWriteCopyBudget_AttemptClocks(t *testing.T) {
	t.Cleanup(common.SwapWriteCopyFloorForTest(0)) // the router's own 60s floor

	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceGrpc)
	require.NoError(t, err)
	chainParser.SetSpec(spectypes.Spec{Index: "SUI", Enabled: true, AverageBlockTime: 400})
	server := &RPCSmartRouterServer{chainParser: chainParser}

	message := func(path string, stateful uint32) chainlib.ProtocolMessage {
		gm := &rpcInterfaceMessages.GrpcMessage{Path: path}
		gm.SetChainFamily(common.ChainFamilySui)
		api := &spectypes.Api{Name: path, Category: spectypes.SpecCategory{Stateful: stateful}}
		return chainlib.NewProtocolMessage(&mockChainMessage{apiInterface: spectypes.APIInterfaceGrpc, api: api, rpcMessage: gm}, nil, nil, "test", "127.0.0.1")
	}

	execute := message(suiGRPCExecuteMethod, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	grpcMessage, ok := execute.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	require.True(t, ok)
	require.True(t, grpcMessage.IsChainListWrite(), "premise: the message is Sui's gRPC write")
	window, budget := server.attemptClocks(execute)
	processing, stateMachineWindow := server.GetProcessingTimeout(execute)
	require.Equal(t, 80*time.Second, stateMachineWindow, "premise: the state machine runs Sui's execute on its 80s window")
	require.Greater(t, processing, budget, "premise: the processing budget is longer")
	require.Equal(t, 80*time.Second, budget, "Sui's execute keeps its 80s window as its copies' budget")
	_, averageBlockTime, _, _ := chainParser.ChainBlockStats()
	require.Equal(t, chainlib.GetRelayTimeout(execute, averageBlockTime), window,
		"the window QoS and the reflection pre-check read is not the 80s pin")
	require.Less(t, window, stateMachineWindow, "premise: the pin is longer than the send path's window")

	otherWrite := message("sui.rpc.v2.ExampleService/OtherWrite", common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	otherWindow, otherBudget := server.attemptClocks(otherWrite)
	require.Less(t, otherWindow, 60*time.Second, "premise: a write the code does not widen keeps its short window")
	require.Equal(t, 60*time.Second, otherBudget, "a write with a short window gets the floor")

	read := message("sui.rpc.v2.LedgerService/GetServiceInfo", 0)
	_, readBudget := server.attemptClocks(read)
	readProcessing, _ := server.GetProcessingTimeout(read)
	require.Equal(t, readProcessing, readBudget, "a read's attempt lives the processing budget, as before")
}
