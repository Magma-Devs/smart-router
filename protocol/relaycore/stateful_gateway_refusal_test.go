package relaycore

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
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// sendRestReply hands the processor a completed REST attempt with the given status and body — the
// shape the direct-RPC path produces for any answered request: err == nil, and the verdict on
// whether it is a node error left to the message's CheckResponseError.
func sendRestReply(relayProcessor *RelayProcessor, provider string, delay time.Duration, status int, body string) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	relayProcessor.SetResponse(&RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:        &pairingtypes.RelayReply{Data: []byte(body), LatestBlock: 1},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   status,
		},
	})
}

// newStatefulRestProcessor builds a relay processor for a stateful REST write broadcast to two
// providers, the way a transaction submit fans out.
func newStatefulRestProcessor(t *testing.T) *RelayProcessor {
	t.Helper()
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("/cosmos/tx/v1beta1/txs", []byte("data"), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
	usedProviders := routersession.NewUsedProviders(nil)
	relayProcessor := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, RelayProcessorMetrics, newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateful))

	// A fresh relay's selection lock is free, so this takes it at once. A deadline here only failed
	// the setup when a loaded run descheduled the test for longer than it (TryLockSelection checks
	// the context first); newStatefulBroadcastProcessor takes it the same way.
	require.NoError(t, usedProviders.TryLockSelection(ctx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"gateway@test": &routersession.SessionInfo{}, "node@test": &routersession.SessionInfo{}}, nil)
	return relayProcessor
}

// TestStatefulBroadcastWaitsThroughGatewayRefusal reproduces the Stellar testnet write: two
// upstreams receive the same transaction, the gateway in front of one answers at once with an empty
// 404 (it does not route the path), and the node behind the other answers later. The empty 404 is
// not an answer, so the broadcast must keep waiting and return the node's reply.
func TestStatefulBroadcastWaitsThroughGatewayRefusal(t *testing.T) {
	relayProcessor := newStatefulRestProcessor(t)

	go sendRestReply(relayProcessor, "gateway@test", 5*time.Millisecond, http.StatusNotFound, "")
	go sendRestReply(relayProcessor, "node@test", 80*time.Millisecond, http.StatusOK, "ok")

	// The window closes after the gateway's refusal and before the node's answer. Waiting must not
	// end here: the refusal is a node error, and the write has one upstream still executing it.
	shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	require.Error(t, relayProcessor.WaitForResults(shortCtx), "an empty 404 ended the wait — it was counted as the answer")
	hasResults, _ := relayProcessor.HasRequiredNodeResults(1)
	require.False(t, hasResults, "an empty 404 satisfied the stateful relay")
	successes, nodeErrors, _, protocolErrors := relayProcessor.GetResults()
	require.Equal(t, 0, successes)
	require.Equal(t, 1, nodeErrors)
	require.Equal(t, 0, protocolErrors)

	// Now the node answers, and that answer is the one returned.
	longCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, relayProcessor.WaitForResults(longCtx))
	hasResults, _ = relayProcessor.HasRequiredNodeResults(1)
	require.True(t, hasResults)

	returnedResult, err := relayProcessor.ProcessingResult()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, returnedResult.StatusCode)
	require.Equal(t, "ok", string(returnedResult.Reply.Data))
	require.Equal(t, "node@test", returnedResult.ProviderInfo.ProviderAddress)
}

// newStatefulGraphQLProcessor builds a relay processor for a GraphQL mutation broadcast to two
// providers, the way a Sui or Fuel transaction submit fans out.
func newStatefulGraphQLProcessor(t *testing.T) *RelayProcessor {
	t.Helper()
	ctx := context.Background()
	chainParser, err := chainlib.NewGraphQLChainParser()
	require.NoError(t, err)
	chainParser.SetSpec(spectypes.Spec{
		Index:            "SUI",
		Enabled:          true,
		AverageBlockTime: 400,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGraphQL, Type: http.MethodPost},
			Apis: []*spectypes.Api{{
				Name:         "executeTransaction",
				Enabled:      true,
				ComputeUnits: 100,
				Category:     spectypes.SpecCategory{Stateful: 1},
				BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			}},
		}},
	})
	mutation := []byte(`{"query":"mutation { executeTransaction(transactionDataBcs: \"x\", signatures: [\"y\"]) { effects { status } } }"}`)
	chainMsg, err := chainParser.ParseMsg("", mutation, http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
	usedProviders := routersession.NewUsedProviders(nil)
	relayProcessor := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, RelayProcessorMetrics, newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateful))

	// A fresh relay's selection lock is free, so this takes it at once. A deadline here only failed
	// the setup when a loaded run descheduled the test for longer than it (TryLockSelection checks
	// the context first); newStatefulBroadcastProcessor takes it the same way.
	require.NoError(t, usedProviders.TryLockSelection(ctx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"gateway@test": &routersession.SessionInfo{}, "node@test": &routersession.SessionInfo{}}, nil)
	return relayProcessor
}

// TestStatefulGraphQLBroadcastWaitsThroughGatewayBody is the GraphQL twin of
// TestStatefulBroadcastWaitsThroughGatewayRefusal (MAG-4369), from the Fuel Sepolia writes of
// 2026-10-15: the gateway in front of one upstream answers at once with its own JSON under a 200,
// never forwarding the transaction, and the node behind the other executes it. Neither body below
// is a GraphQL response, so the broadcast must keep waiting and return the node's reply, not tell
// the client its transaction failed while it lands.
func TestStatefulGraphQLBroadcastWaitsThroughGatewayBody(t *testing.T) {
	executed := `{"data":{"executeTransaction":{"effects":{"status":"SUCCESS"}}}}`
	for _, gatewayBody := range []string{`{"error":"Invalid API key"}`, `{}`, `{"data":null}`} {
		t.Run(gatewayBody, func(t *testing.T) {
			relayProcessor := newStatefulGraphQLProcessor(t)

			go sendRestReply(relayProcessor, "gateway@test", 5*time.Millisecond, http.StatusOK, gatewayBody)
			go sendRestReply(relayProcessor, "node@test", 80*time.Millisecond, http.StatusOK, executed)

			shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			require.Error(t, relayProcessor.WaitForResults(shortCtx), "the gateway's body ended the wait — it was counted as the answer")
			hasResults, _ := relayProcessor.HasRequiredNodeResults(1)
			require.False(t, hasResults, "the gateway's body satisfied the stateful relay")
			successes, nodeErrors, _, protocolErrors := relayProcessor.GetResults()
			require.Equal(t, 0, successes)
			require.Equal(t, 1, nodeErrors)
			require.Equal(t, 0, protocolErrors)

			longCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			require.NoError(t, relayProcessor.WaitForResults(longCtx))
			returnedResult, err := relayProcessor.ProcessingResult()
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, returnedResult.StatusCode)
			require.Equal(t, executed, string(returnedResult.Reply.Data))
			require.Equal(t, "node@test", returnedResult.ProviderInfo.ProviderAddress)
		})
	}
}

// TestStatefulBroadcastWaitsThroughProblemDocumentToo: a 404 carrying a problem document is the
// chain's own refusal — a node error like any other non-2xx — so a write keeps waiting for its
// sibling instead of accepting the refusal as the result.
func TestStatefulBroadcastWaitsThroughProblemDocumentToo(t *testing.T) {
	relayProcessor := newStatefulRestProcessor(t)

	problem := `{"type":"https://stellar.org/horizon-errors/not_found","title":"Resource Missing","status":404}`
	go sendRestReply(relayProcessor, "gateway@test", 5*time.Millisecond, http.StatusNotFound, problem)
	go sendRestReply(relayProcessor, "node@test", 80*time.Millisecond, http.StatusOK, "ok")

	shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	require.Error(t, relayProcessor.WaitForResults(shortCtx), "a JSON 404 ended the wait — it was counted as the answer")
	hasResults, _ := relayProcessor.HasRequiredNodeResults(1)
	require.False(t, hasResults)

	longCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, relayProcessor.WaitForResults(longCtx))
	returnedResult, err := relayProcessor.ProcessingResult()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, returnedResult.StatusCode)
	require.Equal(t, "node@test", returnedResult.ProviderInfo.ProviderAddress)
}

// TestStatefulBroadcastPrefersTheHashOverDuplicate: a write goes to every node; the one that
// broadcasts it answers 201 with the transaction hash, the others answer 409 DUPLICATE because the
// transaction is already known. The caller must see the 201, even when the 409s arrive first.
func TestStatefulBroadcastPrefersTheHashOverDuplicate(t *testing.T) {
	relayProcessor := newStatefulRestProcessor(t)

	duplicate := `{"tx_status":"DUPLICATE","hash":"f398"}`
	pending := `{"tx_status":"PENDING","hash":"f398"}`
	go sendRestReply(relayProcessor, "gateway@test", 5*time.Millisecond, http.StatusConflict, duplicate)
	go sendRestReply(relayProcessor, "node@test", 60*time.Millisecond, http.StatusCreated, pending)

	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	require.Error(t, relayProcessor.WaitForResults(shortCtx), "a 409 DUPLICATE ended the wait — it was counted as the answer")

	longCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, relayProcessor.WaitForResults(longCtx))
	returnedResult, err := relayProcessor.ProcessingResult()
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, returnedResult.StatusCode)
	require.Equal(t, pending, string(returnedResult.Reply.Data))
	require.Equal(t, "node@test", returnedResult.ProviderInfo.ProviderAddress)
}

// TestStatefulBroadcastAllDuplicateReturnsTheDuplicate: a client re-sends a transaction that is
// already known everywhere. Every node answers 409 DUPLICATE, and the caller sees that answer as-is.
func TestStatefulBroadcastAllDuplicateReturnsTheDuplicate(t *testing.T) {
	relayProcessor := newStatefulRestProcessor(t)

	duplicate := `{"tx_status":"DUPLICATE","hash":"f398"}`
	go sendRestReply(relayProcessor, "gateway@test", 5*time.Millisecond, http.StatusConflict, duplicate)
	go sendRestReply(relayProcessor, "node@test", 20*time.Millisecond, http.StatusConflict, duplicate)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, relayProcessor.WaitForResults(ctx), "both answered, nothing left in flight")
	hasResults, _ := relayProcessor.HasRequiredNodeResults(1)
	require.False(t, hasResults, "two duplicates are not a success")

	returnedResult, err := relayProcessor.ProcessingResult()
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, returnedResult.StatusCode)
	require.Equal(t, duplicate, string(returnedResult.Reply.Data))
}

// TestStatefulBroadcastAllTryAgainLaterReturnsTheNodesReply: every node answers Horizon's
// 503 {"tx_status":"TRY_AGAIN_LATER"} — nothing was submitted, a retry is safe. The caller must get
// that reply (status and body), not a router-made 500.
func TestStatefulBroadcastAllTryAgainLaterReturnsTheNodesReply(t *testing.T) {
	relayProcessor := newStatefulRestProcessor(t)

	tryAgain := `{"tx_status":"TRY_AGAIN_LATER","hash":"0007"}`
	go sendRestReply(relayProcessor, "gateway@test", 5*time.Millisecond, http.StatusServiceUnavailable, tryAgain)
	go sendRestReply(relayProcessor, "node@test", 20*time.Millisecond, http.StatusServiceUnavailable, tryAgain)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, relayProcessor.WaitForResults(ctx), "both answered, nothing left in flight")
	hasResults, _ := relayProcessor.HasRequiredNodeResults(1)
	require.False(t, hasResults)

	returnedResult, err := relayProcessor.ProcessingResult()
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, returnedResult.StatusCode)
	require.Equal(t, tryAgain, string(returnedResult.Reply.Data))
}
