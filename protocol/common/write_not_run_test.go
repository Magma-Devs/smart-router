package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A verdict the registry marks as a write the node did not run (WriteNotRun) is the caller's, the
// node's word on a method, or the chain's refusal: never one that puts the endpoint at fault, a
// throttle, a data scope answer, or one that may have reached the node. A write reads every one of
// those as a copy that may have run, so the two cannot meet on one verdict.
func TestWriteNotRunVerdictsAreRefusals(t *testing.T) {
	marked := 0
	for _, routerError := range errorRegistry {
		if !routerError.WriteNotRun {
			continue
		}
		marked++
		require.False(t, routerError.EndpointAtFault(), routerError.Name)
		require.False(t, routerError.IsRateLimited(), routerError.Name)
		require.False(t, routerError.MayHaveReachedNode, routerError.Name)
		require.NotEqual(t, SubCategoryDataScope, routerError.SubCategory, routerError.Name)
	}
	require.NotZero(t, marked)
	for _, mayHaveRun := range []*RouterError{
		RouterErrorUnknown, RouterErrorChainTxAlreadyKnown, RouterErrorChainNonceTooLow, RouterErrorChainInvalidSequence,
		RouterErrorNodeAborted, RouterErrorNodeResourceNotFound, RouterErrorNodeResourceUnavailable, RouterErrorChainTxNotFound,
		RouterErrorChainStarknetDuplicateTx, RouterErrorChainBitcoinAlreadyInChain,
	} {
		require.False(t, mayHaveRun.WriteNotRun, "%s may be this very write, landed or still landing", mayHaveRun.Name)
	}
}
