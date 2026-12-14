package chainlib

import (
	"errors"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// MAG-5861: a check a url's methods list leaves out takes the verdict of the provider's url that
// runs it. These drive resolveBorrowed and admission on hand-built passes; the boot path is driven
// in rpcsmartrouter (node_url_methods_verification_test.go).

func borrowingPass(sibling nodeUrlOutcome) []nodeUrlOutcome {
	restricted := common.NodeUrl{Url: "http://restricted:8545", Methods: []string{"eth_call"}}
	return []nodeUrlOutcome{
		{url: restricted, served: restricted, borrowed: []borrowedCheck{{verification: baseCollectionOnly("chain-id"), method: "eth_chainId", sibling: 1}}},
		sibling,
	}
}

func siblingURL() common.NodeUrl { return common.NodeUrl{Url: "http://sibling:8545"} }

func TestResolveBorrowed_TakesTheSiblingsVerdict(t *testing.T) {
	t.Run("passed", func(t *testing.T) {
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: baseCollectionOnly("chain-id")}}})
		resolveBorrowed(outcomes, verifyOptions{})
		require.Len(t, outcomes[0].checks, 1)
		check := outcomes[0].checks[0]
		require.NoError(t, check.err)
		require.True(t, check.kept, "the url was not asked: its verdict is kept, not run")
		require.NotEmpty(t, check.checkedAt)
		admission, err := admissionFrom(outcomes)
		require.NoError(t, err)
		require.False(t, admission.URLRefused(0))
		require.True(t, admission.URLAsked(0), "the restricted url was dialed, as a url with no checks of its own is")
	})

	t.Run("failed: the url is refused with its sibling, and only the sibling is struck", func(t *testing.T) {
		wrongChain := &VerificationFailure{Check: "chain-id", Err: errors.New("expected 0x1, got 0x89")}
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: baseCollectionOnly("chain-id"), err: wrongChain}}})
		resolveBorrowed(outcomes, verifyOptions{})
		check := outcomes[0].checks[0]
		require.ErrorIs(t, check.err, wrongChain)
		require.Equal(t, "chain-id", FailedCheck(check.err))
		admission, _ := admissionFrom(outcomes)
		require.True(t, admission.URLRefused(0))
		require.True(t, admission.URLRefused(1))
		require.False(t, admission.URLRefusalRan(0), "the failure was found at the sibling, which carries the strike")
		require.True(t, admission.URLRefusalRan(1))
	})

	t.Run("no verdict at the sibling: not run, which is no strike", func(t *testing.T) {
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: &VerificationFailure{Check: CheckConnect, Err: errors.New("connect: refused")}})
		resolveBorrowed(outcomes, verifyOptions{})
		check := outcomes[0].checks[0]
		require.Equal(t, CheckNotRun, FailedCheck(check.err))
		require.True(t, inconclusive(check.err))
		admission, _ := admissionFrom(outcomes)
		require.False(t, admission.URLRefusalRan(0))
	})

	t.Run("a retry keeps the url's verdict when the sibling gives none this time", func(t *testing.T) {
		previous := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: baseCollectionOnly("chain-id")}}})
		resolveBorrowed(previous, verifyOptions{})
		retry := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: ErrNotAskedHeldOff})
		opts := verifyOptions{only: map[CheckID]struct{}{{Name: CheckConnect}: {}}, previous: previous}
		resolveBorrowed(retry, opts)
		check := retry[0].checks[0]
		require.NoError(t, check.err, "the passed verdict from the retried pass stands")
		require.True(t, check.kept)
	})
}

// A retry keeps only the verdicts a url gave itself, and takes the borrowed ones afresh.
func TestOwnChecks_DropsBorrowedVerdicts(t *testing.T) {
	own := checkOutcome{verification: baseCollectionOnly("trustless-rpc")}
	borrowed := checkOutcome{verification: baseCollectionOnly("chain-id"), kept: true, checkedAt: "p/abc"}
	require.Equal(t, []checkOutcome{own}, ownChecks([]checkOutcome{own, borrowed}))
}

func TestCheckOutsideMethods(t *testing.T) {
	chainID := baseCollectionOnly("chain-id")
	chainID.ParseDirective.ApiName = "eth_chainId"
	pruning := baseCollectionOnly("pruning")
	pruning.ParseDirective.ApiName = "eth_getBlockByNumber"
	pruning.Value, pruning.LatestDistance = "", 128

	_, outside := checkOutsideMethods(common.NodeUrl{}, chainID, "eth_blockNumber", true)
	require.False(t, outside, "a url with no list takes every method")

	method, outside := checkOutsideMethods(common.NodeUrl{Methods: []string{"eth_call"}}, chainID, "eth_blockNumber", true)
	require.True(t, outside)
	require.Equal(t, "eth_chainId", method)

	_, outside = checkOutsideMethods(common.NodeUrl{Methods: []string{"eth_chainId"}}, chainID, "eth_blockNumber", true)
	require.False(t, outside)

	method, outside = checkOutsideMethods(common.NodeUrl{Methods: []string{"eth_getBlockByNumber"}}, pruning, "eth_blockNumber", true)
	require.True(t, outside, "a check measured from the head needs the head read's method too")
	require.Equal(t, "eth_blockNumber", method)

	_, outside = checkOutsideMethods(common.NodeUrl{Methods: []string{"eth_getBlockByNumber", "eth_blockNumber"}}, pruning, "eth_blockNumber", true)
	require.False(t, outside)
}
