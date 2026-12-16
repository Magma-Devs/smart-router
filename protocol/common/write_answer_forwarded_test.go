package common

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// writeAnswerForwardedCodes is every verdict the registry flags WriteAnswerForwarded, by code: the
// verdicts whose reply to a write copy under a status other than a 2xx, 401, 402, 403 and 429 goes
// back as it came when no copy may have run. Pinned so that any change to the set is a deliberate
// diff: a row added later leaves a write's copy one that may have run until it is flagged here.
var writeAnswerForwardedCodes = []uint32{
	2001, 2002, 2008, 2009, 2010, 2016, 2017, 2018, 2023, 2024, 2026, 2027,
	3001, 3002, 3003, 3004, 3005, 3006, 3008, 3009, 3010, 3011, 3012, 3013, 3014, 3015, 3016,
	3101, 3102, 3103, 3104, 3105, 3106, 3107, 3108,
	3201, 3202, 3203, 3204, 3205, 3206, 3207, 3208,
	3302, 3303, 3304, 3305, 3306, 3307, 3308, 3309, 3310, 3311,
	3320, 3321, 3322, 3323, 3324, 3325, 3326, 3327, 3328, 3329, 3330, 3331, 3332, 3334,
	3341, 3342, 3344, 3345, 3346, 3347, 3348,
	3360, 3361, 3362,
	4001, 4002, 4003, 4004, 4005, 4006, 4007,
}

func TestWriteAnswerForwardedIsThePinnedSet(t *testing.T) {
	var flagged []uint32
	for _, routerError := range errorRegistry {
		if routerError.WriteAnswerForwarded {
			flagged = append(flagged, routerError.Code)
		}
	}
	slices.Sort(flagged)
	require.Equal(t, writeAnswerForwardedCodes, flagged,
		"the verdicts whose reply to a write goes back as it came changed: update writeAnswerForwardedCodes on purpose")
}

// No flagged verdict is one a write reads as a copy that may have run: one that puts the endpoint at
// fault, a throttle, one that may have reached the node (CometBFT's commit timeout among them),
// EIP-1474's generic -32001 and -32002, the catch-alls, or the transaction already known.
func TestWriteAnswerForwardedLeavesOutWhatMayHaveRun(t *testing.T) {
	for _, routerError := range errorRegistry {
		if !routerError.WriteAnswerForwarded {
			continue
		}
		require.False(t, routerError.EndpointAtFault(), routerError.Name)
		require.False(t, routerError.IsRateLimited(), routerError.Name)
		require.False(t, routerError.MayHaveReachedNode, routerError.Name)
	}
	for _, mayHaveRun := range []*RouterError{
		RouterErrorUnknown, RouterErrorNodeUnrecognizedError, RouterErrorNodeAborted,
		RouterErrorNodeResourceNotFound, RouterErrorNodeResourceUnavailable,
		RouterErrorChainTxAlreadyKnown, RouterErrorChainStarknetDuplicateTx, RouterErrorChainBitcoinAlreadyInChain,
	} {
		require.False(t, mayHaveRun.WriteAnswerForwarded, "%s may be this very write, landed or still landing, or says nothing of it", mayHaveRun.Name)
	}
}
