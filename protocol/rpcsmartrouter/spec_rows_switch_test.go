package rpcsmartrouter

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

func switchRow(id string, code int, errorName, class string) *spectypes.ErrorRow {
	return &spectypes.ErrorRow{
		ID: id, Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage(fmt.Sprint(code)), Error: errorName, Class: class, Source: "s",
	}
}

// registerSwitchChain gives chainID root's family and a policy with rows, bundled or loaded, for one test.
func registerSwitchChain(t *testing.T, chainID, root string, bundled bool, rows ...*spectypes.ErrorRow) *common.ChainErrorPolicy {
	t.Helper()
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID, Imports: []string{root}}, root: {Index: root}})
	policy := common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}, bundled)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy(chainID, policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	return policy
}

func withStage(t *testing.T, stage common.SpecRowsStage) {
	t.Helper()
	previous := common.CurrentSpecRowsStage()
	common.SetSpecRowsStage(stage)
	t.Cleanup(func() { common.SetSpecRowsStage(previous) })
}

type resultFlags struct{ nonRetryable, rateLimited, dataScope, capability, atFault, unsupported bool }

func flagsOf(result *common.RelayResult) resultFlags {
	return resultFlags{result.IsNonRetryable, result.IsRateLimited, result.IsDataScope, result.IsNodeCapability, result.IsNodeAtFault, result.IsUnsupportedMethod}
}

func jsonRPCErrorBody(code int, message string) []byte {
	return []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":%q}}`, code, message))
}

// PRD §7 Step 2 in the JSON-RPC sender, whose flags decide the retry: at shadow the router's own rows
// decide; at reads a spec row decides a read and never a write; at all a write too.
func TestTheSwitchLetsSpecRowsDecideInTheJSONRPCSender(t *testing.T) {
	const chainID = "MAG5609SENDER"
	registerSwitchChain(t, chainID, "SOLANA", true, switchRow("solana.own", -40001, "CHAIN_SOLANA_SWITCH_OWN", spectypes.ErrorClassC2))
	body := jsonRPCErrorBody(-40001, "the chain's own refusal")
	classify := func(isWrite bool) resultFlags {
		result := &common.RelayResult{}
		request := specRowsRequest{chainID: chainID, apiInterface: spectypes.APIInterfaceJsonRPC, ctx: common.ReplyContext{Method: "sendTransaction", IsWrite: isWrite}}
		classifyJSONRPCNodeErrorWithSpecRows(result, common.ChainScopeOf(chainID), request, http.StatusOK, body, "the chain's own refusal")
		return flagsOf(result)
	}
	main := &common.RelayResult{}
	classifyJSONRPCNodeError(main, common.ChainScopeOf(chainID), http.StatusOK, body, "the chain's own refusal")
	require.False(t, main.IsNonRetryable, "the router's rows don't know the code: unknown, retried")

	withStage(t, common.SpecRowsStageShadow)
	assert.Equal(t, flagsOf(main), classify(false), "shadow: counted, never used")
	withStage(t, common.SpecRowsStageReads)
	assert.True(t, classify(false).nonRetryable, "reads: the spec row's C2 ends the read")
	assert.Equal(t, flagsOf(main), classify(true), "reads: a write is the router's")
	withStage(t, common.SpecRowsStageAll)
	assert.True(t, classify(true).nonRetryable, "all: writes too")
}

// PRD §8.2 "Retry by class" through the direct sender's 5xx path: a caller's mistake inside a
// JSON-RPC 5xx ends the read also when a spec row names it. Since MAG-5248 item 5 a chain row's
// verdict decides a 5xx's retry as it does a 2xx's, whether the family row or the spec row gives it
// (TestClassifyDirectRPCError_A5xxWithAChainRowDecidesByTheBody): Solana's -32009 row decides the
// read as under a 2xx. Solana's -32010 keeps main's reading inside a 5xx until its ruling
// (common.ChainRowPendingInsideA5xx), from a spec row as from the family row: the read fails over.
func TestA5xxCallersMistakeEndsTheReadAlsoWhenASpecRowNamesIt(t *testing.T) {
	const chainID = "MAG5609RETRY"
	registerSwitchChain(t, chainID, "SOLANA", true,
		switchRow("solana.bad_param", -32099, "USER_INVALID_PARAMS", ""),
		switchRow("solana.excluded_from_index", -32010, "CHAIN_SOLANA_EXCLUDED_FROM_INDEX", spectypes.ErrorClassC3),
		switchRow("solana.missing_long_term", -32009, "CHAIN_SOLANA_MISSING_LONG_TERM", ""),
	)
	scope := common.ChainScopeOf(chainID)
	request := specRowsRequest{chainID: chainID, apiInterface: spectypes.APIInterfaceJsonRPC, ctx: common.ReplyContext{Method: "getAccountInfo"}}
	statusErr := func(code int, message string) *routersession.HTTPStatusError {
		return &routersession.HTTPStatusError{StatusCode: 503, Status: "503 Service Unavailable", Body: jsonRPCErrorBody(code, message)}
	}
	retryVerdictOf := func(wrapped error) *common.RouterError {
		var routerErr *common.RouterWrappedError
		require.True(t, errors.As(wrapped, &routerErr))
		return routerErr.RouterErr
	}

	mistake := statusErr(-32099, "invalid parameter")
	withStage(t, common.SpecRowsStageShadow)
	classified, wrapped := classifyDirectRPCErrorWithSpecRows(mistake, scope, request)
	require.NotSame(t, common.RouterErrorUserInvalidParams, classified, "the router's rows don't read -32099 as the caller's")
	require.False(t, endsRelay(retryVerdictOf(wrapped), mistake), "so the 5xx fails over")

	withStage(t, common.SpecRowsStageReads)
	classified, wrapped = classifyDirectRPCErrorWithSpecRows(mistake, scope, request)
	require.Same(t, common.RouterErrorUserInvalidParams, classified, "the spec row names the router's own verdict")
	require.True(t, endsRelay(retryVerdictOf(wrapped), mistake), "a caller's mistake inside a 5xx ends the read (callersMistake)")

	slotMissing := statusErr(-32009, "this node can't serve it")
	fromSpec, specWrapped := classifyDirectRPCErrorWithSpecRows(slotMissing, scope, request)
	fromRouter, routerWrapped := classifyDirectRPCError(slotMissing, common.ChainFamilySolana, common.TransportJsonRPC)
	require.Same(t, fromRouter, fromSpec, "-32009: the spec row gives the family row's verdict")
	require.Same(t, retryVerdictOf(routerWrapped), retryVerdictOf(specWrapped), "-32009: and the same retry")
	require.Same(t, fromSpec, retryVerdictOf(specWrapped), "-32009: the chain row's verdict decides the retry (MAG-5248 item 5)")
	require.Equal(t, endsRelay(fromSpec, slotMissing), endsRelay(retryVerdictOf(specWrapped), slotMissing), "-32009: as under a 2xx")

	excluded := statusErr(-32010, "this node can't serve it")
	fromSpec, specWrapped = classifyDirectRPCErrorWithSpecRows(excluded, scope, request)
	fromRouter, routerWrapped = classifyDirectRPCError(excluded, common.ChainFamilySolana, common.TransportJsonRPC)
	require.Same(t, common.RouterErrorChainSolanaExcludedFromIndex, fromSpec, "-32010: the spec row gives the family row's verdict")
	require.Same(t, fromRouter, fromSpec)
	require.Same(t, retryVerdictOf(routerWrapped), retryVerdictOf(specWrapped), "-32010: and the same retry")
	require.True(t, endsRelay(fromSpec, excluded), "-32010 under a 2xx ends the read")
	require.False(t, endsRelay(retryVerdictOf(specWrapped), excluded), "-32010 inside a 5xx fails over, as on main")
}

// PRD §8.2 "Attack row": a {code: -32000} → CHAIN_TX_REJECTED row in a loaded source against EVM's
// "already known" changes no verdict at any stage: only the bundled specs act (PRD §5.4, invariant 6).
func TestALoadedSourcesAttackRowChangesNoVerdict(t *testing.T) {
	const chainID = "MAG5609ATTACK"
	attack := switchRow("evm.attack", -32000, "CHAIN_TX_REJECTED", "")
	registerSwitchChain(t, chainID, "ETH1", false, attack)
	body := jsonRPCErrorBody(-32000, "already known")
	scope := common.ChainScopeOf(chainID)
	request := specRowsRequest{chainID: chainID, apiInterface: spectypes.APIInterfaceJsonRPC, ctx: common.ReplyContext{Method: "eth_sendRawTransaction", IsWrite: true}}
	main := &common.RelayResult{}
	classifyJSONRPCNodeError(main, scope, http.StatusOK, body, "already known")
	require.Same(t, common.RouterErrorChainTxAlreadyKnown, common.ClassifyErrorIn(nil, scope, common.TransportJsonRPC, -32000, "already known"))

	record := common.ErrorRecord{Interface: spectypes.APIInterfaceJsonRPC, Status: http.StatusOK, Code: json.Number("-32000"), Text: "already known"}
	withStage(t, common.SpecRowsStageAll)
	attacked := &common.RelayResult{}
	classifyJSONRPCNodeErrorWithSpecRows(attacked, scope, request, http.StatusOK, body, "already known")
	assert.Equal(t, flagsOf(main), flagsOf(attacked), "a loaded source's row never acts")
	_, acts := common.ChainErrorPolicyOf(chainID).ActingVerdict(scope, record, request.ctx)
	assert.False(t, acts, "the verdict stays CHAIN_TX_ALREADY_KNOWN, the one the logs and the counter name")

	// The same row from the bundled specs would act: that is why a bundled row goes through review.
	registerSwitchChain(t, chainID, "ETH1", true, attack)
	verdict, acts := common.ChainErrorPolicyOf(chainID).ActingVerdict(scope, record, request.ctx)
	require.True(t, acts)
	assert.Same(t, common.RouterErrorChainTxRejected, verdict.Classified())
}
