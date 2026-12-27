package relaycore

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

const suiNullTransaction = `{"data":{"transaction":null}}`

// suiLookupProtocolMessage is a Sui transaction looked up by its digest (MAG-4909 R23), parsed
// through the real GraphQL chain parser.
func suiLookupProtocolMessage(t *testing.T) chainlib.ProtocolMessage {
	t.Helper()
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
				Name: "transaction", Enabled: true, ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			}},
		}},
	})
	chainMessage, err := chainParser.ParseMsg("", []byte(`{"query":"{ transaction(digest: \"x\") { digest } }"}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	return chainlib.NewProtocolMessage(chainMessage, nil, &pairingtypes.RelayPrivateData{}, "dapp", "127.0.0.1")
}

// suiNullTransactionResponse is a null transaction as sendGraphQLRelay hands it over: a node error
// marked as a not-found answer.
func suiNullTransactionResponse() *RelayResponse {
	response := graphQLNodeErrorResponse("provider-a", suiNullTransaction)
	response.RelayResult.IsNotFoundAnswer = true
	return response
}

// TestResultsManager_NotFoundAnswerUnderCrossValidation (MAG-5121 P6, MAG-4909 R23): a null Sui
// transaction is a node error for a read that asks one provider at a time, so that another
// provider is asked, and an answer under cross-validation, whose providers agree on the null as on
// any other reply. Filed as a node error there, a transaction no provider holds failed the quorum
// with HTTP 500 where it used to be the null.
func TestResultsManager_NotFoundAnswerUnderCrossValidation(t *testing.T) {
	protocolMessage := suiLookupProtocolMessage(t)
	hasError, _ := protocolMessage.CheckResponseError([]byte(suiNullTransaction), http.StatusOK)
	require.True(t, hasError, "setup: the null is a not-found verdict, so the exemption below is what files it")

	t.Run("one provider at a time: a node error", func(t *testing.T) {
		resultsManager := newResultsManager(1, "SUI", common.ErrorSourceClient, false)
		require.Error(t, resultsManager.SetResponse(suiNullTransactionResponse(), protocolMessage))
		successes, nodeErrors, _ := resultsManager.GetResultsData()
		require.Empty(t, successes)
		require.Len(t, nodeErrors, 1)
	})

	t.Run("cross-validation: an answer", func(t *testing.T) {
		resultsManager := newResultsManager(1, "SUI", common.ErrorSourceClient, true)
		require.NoError(t, resultsManager.SetResponse(suiNullTransactionResponse(), protocolMessage))
		successes, nodeErrors, _ := resultsManager.GetResultsData()
		require.Empty(t, nodeErrors)
		require.Len(t, successes, 1)
		require.False(t, successes[0].IsNodeError, "served without a node-error header")
		require.True(t, successes[0].IsNotFoundAnswer, "and still never cached")
	})

	t.Run("cross-validation: any other error stays a node error", func(t *testing.T) {
		resultsManager := newResultsManager(1, "SUI", common.ErrorSourceClient, true)
		fault := graphQLNodeErrorResponse("provider-a", graphQLErrorReply("boom", "INTERNAL_SERVER_ERROR"))
		require.Error(t, resultsManager.SetResponse(fault, protocolMessage))
		successes, _, _ := resultsManager.GetResultsData()
		require.Empty(t, successes)
	})
}

// TestClassifyStragglerResponse_NotFoundAnswer: a late null agrees with a null consensus, as it
// would have counted at quorum time; a late error is still a node error.
func TestClassifyStragglerResponse_NotFoundAnswer(t *testing.T) {
	protocolMessage := suiLookupProtocolMessage(t)
	consensus := responseContentHash([]byte(suiNullTransaction))

	outcome, hash := classifyStragglerResponse(suiNullTransactionResponse(), consensus, protocolMessage, "")
	require.Equal(t, common.CrossValidationStragglerOutcomeAgreed, outcome)
	require.Equal(t, consensus, hash)

	fault := graphQLNodeErrorResponse("provider-b", graphQLErrorReply("boom", "INTERNAL_SERVER_ERROR"))
	outcome, _ = classifyStragglerResponse(fault, consensus, protocolMessage, "")
	require.Equal(t, common.CrossValidationStragglerOutcomeNodeError, outcome)
}

// TestResultsSummary_SuiNullIsANotFoundAnswer: a null Sui transaction looked up by its digest
// (MAG-4909 R23) counts toward the not-found rule (rulebook R-F) the policy reads, like bitcoind's
// -5 not-found (MAG-4448). A fault, or a provider that could not be reached, is not one: it is not
// the one more provider the rule asks.
func TestResultsSummary_SuiNullIsANotFoundAnswer(t *testing.T) {
	protocolMessage := suiLookupProtocolMessage(t)
	null := func(provider string) *RelayResponse {
		response := suiNullTransactionResponse()
		response.RelayResult.ProviderInfo.ProviderAddress = provider
		return response
	}
	fault := func(provider string) *RelayResponse {
		return graphQLNodeErrorResponse(provider, graphQLErrorReply("boom", "INTERNAL_SERVER_ERROR"))
	}
	unreachable := func(provider string) *RelayResponse {
		return &RelayResponse{Err: errors.New("connection refused"), RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: provider}}}
	}
	for _, test := range []struct {
		name      string
		responses []func(string) *RelayResponse
		want      int
	}{
		{"none", []func(string) *RelayResponse{fault, fault}, 0},
		{"null first", []func(string) *RelayResponse{null}, 1},
		{"a fault, then null", []func(string) *RelayResponse{fault, null}, 1},
		{"null, then null", []func(string) *RelayResponse{null, null}, 2},
		{"null, then a fault", []func(string) *RelayResponse{null, fault}, 1},
		{"null, then a provider that could not be reached", []func(string) *RelayResponse{null, unreachable}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			usedProviders := routersession.NewUsedProviders(nil)
			rp := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, &RelayProcessorMetricsMock{ChainID: "SUI", APIInterface: spectypes.APIInterfaceGraphQL},
				newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateless))
			require.NoError(t, usedProviders.TryLockSelection(ctx))
			sessions := routersession.SessionsMap{}
			for i := range test.responses {
				sessions[fmt.Sprintf("provider-%d", i)] = &routersession.SessionInfo{}
			}
			usedProviders.AddUsed(sessions, nil)
			// The processor records a response when WaitForResults reads it, as the dispatcher's
			// replies are; each provider is released first, as the dispatcher does.
			go func() {
				for i, response := range test.responses {
					provider := fmt.Sprintf("provider-%d", i)
					usedProviders.RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
					rp.SetResponse(response(provider))
				}
			}()
			waitCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(waitCtx)
			require.Equal(t, test.want, rp.GetResultsSummary().NotFoundAnswers)
		})
	}
}

// A late reply the sender found unpaired (Part I §1, C5) is a node error, as the sender filed it,
// even when its bytes hash like the consensus: two opinions about one reply would disagree.
func TestClassifyStragglerResponse_AnUnpairedReplyIsTheSendersNodeError(t *testing.T) {
	protocolMessage := suiLookupProtocolMessage(t)
	consensus := responseContentHash([]byte(suiNullTransaction))
	late := suiNullTransactionResponse()
	late.RelayResult.UnpairedReply = routersession.ErrReplyIDMismatch
	outcome, hash := classifyStragglerResponse(late, consensus, protocolMessage, "")
	require.Equal(t, common.CrossValidationStragglerOutcomeNodeError, outcome)
	require.Equal(t, [32]byte{}, hash)
}
