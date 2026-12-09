package relaycore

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
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// nodeErrorMetricCounter counts the node errors the processor meters on smartrouter_node_errors_total.
type nodeErrorMetricCounter struct {
	RelayProcessorMetricsMock
	nodeErrors atomic.Int32
}

func (c *nodeErrorMetricCounter) SetRelayNodeErrorMetric(chainId, apiInterface, providerAddress, method string) {
	c.nodeErrors.Add(1)
}

// MAG-5250, Part I R-0.3: a caller's mistake (C2) is the same from every provider and no provider's
// fault, so it moves no provider failure count: not smartrouter_node_errors_total, and not the
// router's own node-error tally. A node error of any other class is counted, as before.
func TestRelayProcessor_ACallersMistakeIsNoProvidersNodeError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		nonRetryable bool // the sender's verdict: the caller's mistake
		counted      bool
	}{
		{"the caller's mistake", true, false},
		{"a provider's fault", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
			chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, handler, nil, "../../", nil)
			if closeServer != nil {
				defer closeServer()
			}
			require.NoError(t, err)
			chainMsg, err := chainParser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/17", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			require.NoError(t, err)
			protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
			usedProviders := routersession.NewUsedProviders(nil)
			tally := NewRelayErrorTally()
			metered := &nodeErrorMetricCounter{}

			relayProcessor := NewRelayProcessor(ctx, nil, metered, tallyingGetter{tally},
				newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateless))

			lockCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
			defer cancel()
			require.Nil(t, usedProviders.TryLockSelection(lockCtx))
			usedProviders.AddUsed(routersession.ConsumerSessionsMap{"provider@test1": &routersession.SessionInfo{}}, nil)

			go sendNodeErrorWithDataAndRetryability(relayProcessor, "provider@test1", time.Millisecond,
				[]byte(`{"message":"the node refused the request","code":400}`), tc.nonRetryable)
			waitCtx, waitCancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer waitCancel()
			require.NoError(t, relayProcessor.WaitForResults(waitCtx))

			if !tc.counted {
				require.Zero(t, metered.nodeErrors.Load(), "smartrouter_node_errors_total")
				require.Empty(t, tally.Counts(), "the router's node-error tally")
				return
			}
			require.Equal(t, int32(1), metered.nodeErrors.Load(), "smartrouter_node_errors_total")
			require.Len(t, tally.Counts(), 1, "the router's node-error tally")
		})
	}
}

// ClassOfAnswer reads failureKindOf's order and tells an answer no rule recognises apart from a
// provider fault: only positive evidence makes a provider fault.
func TestClassOfAnswer(t *testing.T) {
	// A chain's not-found row: Solana's -32009 once ticket 5279's registry is on this tree, the only
	// one left then; before it -32009 declares no reason, and bitcoind's other -5 is the row.
	notFoundRow := common.RouterErrorChainSolanaMissingLongTerm
	if notFoundRow.Reason != spectypes.ErrorReasonNotFound {
		notFoundRow = common.RouterErrorChainBitcoinInvalidAddressOrKey
	}
	require.Equal(t, spectypes.ErrorReasonNotFound, notFoundRow.Reason, "setup: %s is a not-found row", notFoundRow.Name)
	for _, tc := range []struct {
		name    string
		status  int
		verdict *common.RouterError
		result  common.RelayResult
		want    AnswerClass
	}{
		{"a 403, whatever the body says", http.StatusForbidden, common.RouterErrorChainExecutionReverted, common.RelayResult{}, AnswerClassRefusesUs},
		{"a key the provider refuses", http.StatusOK, common.RouterErrorNodeUnauthorized, common.RelayResult{}, AnswerClassRefusesUs},
		{"a 429", http.StatusTooManyRequests, nil, common.RelayResult{}, AnswerClassThrottled},
		{"a rate limit inside the reply", http.StatusOK, nil, common.RelayResult{IsRateLimited: true}, AnswerClassThrottled},
		{"a revert", http.StatusOK, common.RouterErrorChainExecutionReverted, common.RelayResult{}, AnswerClassCallersMistake},
		{"the sender's non-retryable verdict", http.StatusOK, nil, common.RelayResult{IsNonRetryable: true}, AnswerClassCallersMistake},
		{"a not-found row", http.StatusOK, notFoundRow, common.RelayResult{}, AnswerClassCannotServe},
		{"a pruned state", http.StatusOK, common.RouterErrorChainStatePruned, common.RelayResult{}, AnswerClassCannotServe},
		{"a node at fault", http.StatusOK, common.RouterErrorChainNEARNotSyncedYet, common.RelayResult{}, AnswerClassProviderFault},
		{"the sender's at-fault verdict", http.StatusOK, nil, common.RelayResult{IsNodeAtFault: true}, AnswerClassProviderFault},
		{"an error no rule recognises", http.StatusOK, common.RouterErrorUnknown, common.RelayResult{}, AnswerClassUnknown},
		// NODE_UNRECOGNIZED_ERROR is two of Part I's rows by its status: unknown under a 2xx, a 1xx or
		// a 3xx (R-G), C3 under a 4xx no row recognises.
		{"an error no row recognises inside a 200", http.StatusOK, common.RouterErrorNodeUnrecognizedError, common.RelayResult{}, AnswerClassUnknown},
		{"the same inside a 200, flagged capability by the sender", http.StatusOK, common.RouterErrorNodeUnrecognizedError, common.RelayResult{IsNodeCapability: true}, AnswerClassUnknown},
		{"a redirect no row recognises", http.StatusMovedPermanently, common.RouterErrorNodeUnrecognizedError, common.RelayResult{}, AnswerClassUnknown},
		{"a 4xx no row recognises", http.StatusConflict, common.RouterErrorNodeUnrecognizedError, common.RelayResult{}, AnswerClassCannotServe},
		// The same verdict as a row names it on purpose (Tron's "id must be legal block hash.", a node
		// behind the others) is a reply that row recognises: C3, "behind", under any status.
		{"the verdict a row names on purpose, inside a 200", http.StatusOK, common.RouterErrorNodeUnrecognizedErrorNamedByRow, common.RelayResult{IsNodeCapability: true}, AnswerClassCannotServe},
		{"no verdict at all", http.StatusOK, nil, common.RelayResult{}, AnswerClassUnknown},
	} {
		require.Equal(t, tc.want, ClassOfAnswer(tc.status, tc.verdict, tc.result), tc.name)
	}
}
