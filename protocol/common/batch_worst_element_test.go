package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Rulebook Part I R-O: "Worst element - the order, worst first: C6, C4, C5 / unknown, C3 (other rows),
// C2, C3 (a not-found row - counted answer, as when forwarded alone, R-D), C1". One verdict per class,
// worst first, each ranked strictly above the next.
func TestRankBatchElement_TheRulebooksOrder(t *testing.T) {
	notFoundRow := &RouterError{Name: "A_CHAIN_NOT_FOUND_ROW", Class: "C3", Reason: "not_found", Retryable: true, SubCategory: SubCategoryDataScope}
	for _, tc := range []struct {
		class   string
		family  ChainFamily
		code    int
		verdict *RouterError
		rank    BatchRank
	}{
		{"C6, the provider refusing the router (401)", ChainFamilyEVM, 0, RouterErrorNodeUnauthorized, BatchRankRefusesUs},
		{"C6, the provider refusing the router (402, 403)", ChainFamilyEVM, 0, RouterErrorNodeAccessDenied, BatchRankRefusesUs},
		{"C4, a rate limit", ChainFamilyEVM, -32090, RouterErrorNodeRateLimited, BatchRankThrottled},
		{"C5, a provider fault", ChainFamilyEVM, -32603, RouterErrorNodeInternalError, BatchRankProviderFault},
		{"C5, a reply not in the protocol's shape", ChainFamilyEVM, 0, RouterErrorNodeMalformedReply, BatchRankProviderFault},
		{"unknown, an error no row reads", ChainFamilyEVM, -31999, RouterErrorNodeUnrecognizedError, BatchRankProviderFault},
		{"unknown, the router's own unknown", ChainFamilyEVM, 0, RouterErrorUnknown, BatchRankProviderFault},
		{"C3, data this provider does not hold", ChainFamilyEVM, -32000, RouterErrorChainStatePruned, BatchRankCannotServe},
		{"C3, a capability this provider lacks", ChainFamilyEVM, -32601, RouterErrorNodeMethodNotFound, BatchRankCannotServe},
		{"C3, a node's -32600", ChainFamilyEVM, -32600, RouterErrorNodeRefusedRequest, BatchRankCannotServe},
		{"C3, a node's -32700", ChainFamilyEVM, -32700, RouterErrorNodeParseError, BatchRankCannotServe},
		{"C2, the caller's mistake", ChainFamilyEVM, -32602, RouterErrorUserInvalidParams, BatchRankCallerError},
		{"C2, an element under id null with -32600", ChainFamilyEVM, -32600, JSONRPCNullIDElementVerdict(-32600), BatchRankCallerError},
		{"C3 by a not-found row: bitcoind's -5", ChainFamilyBitcoin, bitcoinRPCInvalidAddressOrKey, RouterErrorChainTxNotFound, BatchRankNotFoundRow},
		{"C3 by a not-found row: a row declaring it", ChainFamilyEVM, 24, notFoundRow, BatchRankNotFoundRow},
		{"C1, an answer", ChainFamilyEVM, 0, nil, BatchRankAnswer},
	} {
		require.Equal(t, tc.rank, RankBatchElement(tc.family, tc.code, tc.verdict), tc.class)
	}
	require.Less(t, BatchRankAnswer, BatchRankNotFoundRow)
	require.Less(t, BatchRankNotFoundRow, BatchRankCallerError)
	require.Less(t, BatchRankCallerError, BatchRankCannotServe)
	require.Less(t, BatchRankCannotServe, BatchRankProviderFault)
	require.Less(t, BatchRankProviderFault, BatchRankThrottled)
	require.Less(t, BatchRankThrottled, BatchRankRefusesUs)
	// bitcoind's -5 under another family, or the same verdict under another code, is no not-found row.
	require.Equal(t, BatchRankCannotServe, RankBatchElement(ChainFamilyBitcoin, -8, RouterErrorChainBlockNotFound))
}

// R-O: the worst element is the attempt's kind, and each class present adds its side effect once.
func TestBatchReading_WorstElementAndTheClassesPresent(t *testing.T) {
	read := func(verdicts ...*RouterError) *BatchReading {
		reading := &BatchReading{}
		for _, verdict := range verdicts {
			reading.Add(ChainFamilyEVM, 0, verdict)
		}
		return reading
	}

	every := read(nil, nil)
	require.Nil(t, every.Worst, "every element an answer: no error")
	require.Equal(t, 2, every.Answers)
	require.False(t, every.Mixed())
	require.False(t, every.HoldsProviderFault())

	rateLimitBesideFault := read(RouterErrorNodeInternalError, nil, RouterErrorNodeRateLimited)
	require.Same(t, RouterErrorNodeRateLimited, rateLimitBesideFault.Worst, "C4 is worse than C5")
	require.Equal(t, BatchRankThrottled, rateLimitBesideFault.Rank)
	require.True(t, rateLimitBesideFault.HoldsProviderFault(), "the C5 element still counts toward N")
	require.True(t, rateLimitBesideFault.Mixed())
	require.Equal(t, 3, rateLimitBesideFault.Elements)
	require.Equal(t, 1, rateLimitBesideFault.Answers)

	everyRateLimit := read(RouterErrorNodeRateLimited, RouterErrorNodeRateLimited)
	require.False(t, everyRateLimit.Mixed(), "every element a rate limit: the batch was refused for rate")
	require.False(t, everyRateLimit.HoldsProviderFault())

	faultAfterUnknown := read(RouterErrorNodeUnrecognizedError, RouterErrorNodeInternalError, RouterErrorNodeUnrecognizedError)
	require.Same(t, RouterErrorNodeInternalError, faultAfterUnknown.Worst, "C5 stands ahead of an unknown of its rank")
	require.True(t, faultAfterUnknown.HoldsProviderFault())

	firstOfARank := read(RouterErrorNodeMalformedReply, RouterErrorNodeInternalError)
	require.Same(t, RouterErrorNodeMalformedReply, firstOfARank.Worst, "the first element of the worst rank stands")
	require.False(t, firstOfARank.Mixed())

	unknownOnly := read(nil, RouterErrorNodeUnrecognizedError)
	require.False(t, unknownOnly.HoldsProviderFault(), "an unknown is not counted toward N")

	callerBesideNotFound := read(RouterErrorUserInvalidParams, &RouterError{Name: "A_CHAIN_NOT_FOUND_ROW", Class: "C3", Reason: "not_found", Retryable: true, SubCategory: SubCategoryDataScope})
	require.Same(t, RouterErrorUserInvalidParams, callerBesideNotFound.Worst, "C2 is worse than a not-found row")

	var none *BatchReading
	require.False(t, none.Mixed())
	require.False(t, none.HoldsProviderFault())
}

// Part I, the C5 row: "a batch element answered id: null with -32600 or -32700 matches the element the
// router forwarded as the caller wrote it, not a valid Request object, and is C2". Any other code under
// id null is read by its code.
func TestJSONRPCNullIDElementVerdict(t *testing.T) {
	require.Same(t, RouterErrorUserInvalidRequest, JSONRPCNullIDElementVerdict(-32600))
	require.Same(t, RouterErrorUserParseError, JSONRPCNullIDElementVerdict(-32700))
	require.Nil(t, JSONRPCNullIDElementVerdict(-32603))
	require.Nil(t, JSONRPCNullIDElementVerdict(0))
}
