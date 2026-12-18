package chainlib

import (
	"errors"
	"fmt"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-5861: a check a url's methods list leaves out takes the verdict of the provider's url that
// runs it. These drive resolveBorrowed and admission on hand-built passes; the boot path is driven
// in rpcsmartrouter (node_url_methods_verification_test.go).

// trustlessRPC is ETH1's trustless-rpc check: on every url, and any valid answer passes. It tells
// no chain, so a url whose list leaves out eth_getCode takes its sibling's verdict.
func trustlessRPC() VerificationContainer {
	v := baseCollectionOnly("trustless-rpc")
	v.Value = "*"
	v.ParseDirective.ApiName = "eth_getCode"
	return v
}

func borrowingPass(sibling nodeUrlOutcome) []nodeUrlOutcome {
	restricted := common.NodeUrl{Url: "http://restricted:8545", Methods: []string{"eth_call"}}
	return []nodeUrlOutcome{
		{url: restricted, served: restricted, borrowed: []borrowedCheck{{verification: trustlessRPC(), method: "eth_getCode", sibling: 1}}},
		sibling,
	}
}

func siblingURL() common.NodeUrl { return common.NodeUrl{Url: "http://sibling:8545"} }

// wrongValue is a verdict the node gave: an answer that is not the spec's value.
func wrongValue() error {
	return &VerificationFailure{Check: "trustless-rpc", Err: failedFor(ReasonMismatch, errors.New("expected and received are different"))}
}

// chainCheck is ETH1's chain-id check: the url's own node answers for its chain (chainIdentity).
func chainCheck() VerificationContainer {
	v := baseCollectionOnly("chain-id")
	v.Value, v.ParseDirective.ApiName = "0x1", "eth_chainId"
	return v
}

func methodUnknown() error {
	return failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeMethodNotFound, errors.New("the method does not exist/is not available")))
}

func TestResolveBorrowed_TakesTheSiblingsVerdict(t *testing.T) {
	t.Run("passed", func(t *testing.T) {
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: trustlessRPC()}}})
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

	t.Run("failed: the url is refused with its sibling, on the same grace, and the failed run is the sibling's", func(t *testing.T) {
		noCode := wrongValue()
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: trustlessRPC(), err: noCode}}})
		resolveBorrowed(outcomes, verifyOptions{})
		check := outcomes[0].checks[0]
		require.ErrorIs(t, check.err, noCode)
		require.Equal(t, "trustless-rpc", FailedCheck(check.err))
		admission, _ := admissionFrom(outcomes)
		require.True(t, admission.URLRefused(0))
		require.True(t, admission.URLRefused(1))
		require.True(t, admission.URLRefusalRan(0), "the sibling ran the check this pass: what it found counts toward this url's grace too")
		require.True(t, admission.URLRefusalRan(1))
		rerun := admission.Rerun()
		require.False(t, rerun.URLRefused(0), "the failed run is the sibling's: the failed-check counter counts it there alone")
		require.True(t, rerun.URLRefused(1))
	})

	t.Run("failed, kept by the sibling's retry: no new count toward either url's grace", func(t *testing.T) {
		noCode := wrongValue()
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: trustlessRPC(), err: noCode, kept: true}}})
		resolveBorrowed(outcomes, verifyOptions{})
		admission, _ := admissionFrom(outcomes)
		require.True(t, admission.URLRefused(0))
		require.False(t, admission.URLRefusalRan(0), "the sibling kept its verdict from an earlier pass, which counted it then")
		require.False(t, admission.URLRefusalRan(1))
	})

	t.Run("the node does not know the method: taken, and it costs the url nothing, its list keeping the method off it", func(t *testing.T) {
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: trustlessRPC(), err: methodUnknown()}}})
		resolveBorrowed(outcomes, verifyOptions{})
		require.Empty(t, outcomes[0].askItself)
		settleUnlisted(outcomes[0].checks, outcomes[0].unlisted, "p/restricted")
		admission, _ := admissionFrom(outcomes)
		require.False(t, admission.URLRefused(0))
		require.True(t, admission.URLRefused(1), "the sibling's list takes the method: it fails as before")
	})

	// A verdict the sibling's node did not give decides nothing about the node, there or here: the
	// url is asked the check itself (askItself), and is not refused for want of the sibling's.
	noVerdict := []struct {
		name    string
		sibling nodeUrlOutcome
	}{
		{"the sibling could not be dialed", nodeUrlOutcome{err: &VerificationFailure{Check: CheckConnect, Err: errors.New("connect: refused")}}},
		{"the sibling was held off", nodeUrlOutcome{err: ErrNotAskedHeldOff}},
		{"the sibling's gateway answered 503", nodeUrlOutcome{checks: []checkOutcome{{verification: trustlessRPC(), err: failedFor(ReasonRequestFailed, errors.New("503 Service Unavailable"))}}}},
		{"the sibling's node answered an error that is not method-unknown", nodeUrlOutcome{checks: []checkOutcome{{verification: trustlessRPC(), err: failedFor(ReasonNodeError, errors.New("missing trie node"))}}}},
		{"the sibling timed out", nodeUrlOutcome{checks: []checkOutcome{{verification: trustlessRPC(), err: &deadlineFailure{err: errors.New("i/o timeout")}}}}},
		{"the deadline cut the sibling's check off", nodeUrlOutcome{checks: []checkOutcome{{verification: trustlessRPC(), err: errCheckNotRun}}}},
		{"the sibling was rate-limited", nodeUrlOutcome{checks: []checkOutcome{{verification: trustlessRPC(), err: common.RateLimited(errors.New("slow down"), 0)}}}},
		{"the sibling's head read failed", nodeUrlOutcome{checks: []checkOutcome{{verification: trustlessRPC(), err: &VerificationFailure{Check: CheckLatestBlock, Err: errors.New("latest block unavailable: EOF")}}}}},
		{"the sibling did not run the check", nodeUrlOutcome{}},
		{"the sibling failed its own chain-id: its node may be another chain's", nodeUrlOutcome{checks: []checkOutcome{
			{verification: chainCheck(), err: failedFor(ReasonMismatch, errors.New("expected 0x1, got 0x89"))},
			{verification: trustlessRPC()},
		}}},
		{"the sibling's chain-id decided nothing", nodeUrlOutcome{checks: []checkOutcome{
			{verification: chainCheck(), err: failedFor(ReasonRequestFailed, errors.New("500 Internal Server Error"))},
			{verification: trustlessRPC()},
		}}},
	}
	for _, tc := range noVerdict {
		t.Run("not taken: "+tc.name, func(t *testing.T) {
			sibling := tc.sibling
			sibling.url, sibling.served = siblingURL(), siblingURL()
			outcomes := borrowingPass(sibling)
			resolveBorrowed(outcomes, verifyOptions{})
			require.Empty(t, outcomes[0].checks, "no verdict is taken")
			require.Equal(t, []borrowedCheck{{verification: trustlessRPC(), method: "eth_getCode", sibling: 1}}, outcomes[0].askItself, "the url is asked the check itself")
			admission, _ := admissionFrom(outcomes)
			require.False(t, admission.URLRefused(0), "not refused for want of the sibling's verdict")
			require.False(t, admission.URLRefusalRan(0))
		})
	}

	t.Run("a sibling whose chain-id passed gives its verdict", func(t *testing.T) {
		outcomes := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{
			{verification: chainCheck()},
			{verification: trustlessRPC(), err: wrongValue()},
		}})
		resolveBorrowed(outcomes, verifyOptions{})
		require.Empty(t, outcomes[0].askItself)
		admission, _ := admissionFrom(outcomes)
		require.True(t, admission.URLRefused(0))
	})

	t.Run("a retry keeps the url's verdict when the sibling gives none this time", func(t *testing.T) {
		previous := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: trustlessRPC()}}})
		resolveBorrowed(previous, verifyOptions{})
		retry := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: ErrNotAskedHeldOff})
		opts := verifyOptions{only: map[CheckID]struct{}{{Name: CheckConnect}: {}}, previous: previous}
		resolveBorrowed(retry, opts)
		check := retry[0].checks[0]
		require.NoError(t, check.err, "the passed verdict from the retried pass stands")
		require.True(t, check.kept)
	})

	t.Run("a retry keeps the verdict the url was asked itself when the sibling gives none this time", func(t *testing.T) {
		previous := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: ErrNotAskedHeldOff})
		resolveBorrowed(previous, verifyOptions{})
		previous[0].checks = append(previous[0].checks, checkOutcome{verification: trustlessRPC(), askedAfter: true})
		retry := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: ErrNotAskedHeldOff})
		resolveBorrowed(retry, verifyOptions{only: map[CheckID]struct{}{{Name: CheckConnect}: {}}, previous: previous})
		require.Empty(t, retry[0].askItself, "not due: the verdict stands")
		require.Len(t, retry[0].checks, 1)
		require.NoError(t, retry[0].checks[0].err)
		require.True(t, retry[0].checks[0].kept)

		// Due, because it failed: the url is asked it again.
		previous[0].checks[0].err = failedFor(ReasonRequestFailed, errors.New("503 Service Unavailable"))
		retry = borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: ErrNotAskedHeldOff})
		resolveBorrowed(retry, verifyOptions{only: map[CheckID]struct{}{{Name: "trustless-rpc"}: {}}, previous: previous})
		require.Empty(t, retry[0].checks)
		require.Len(t, retry[0].askItself, 1)
	})

	t.Run("a failure a retry keeps from the retried pass counts no second time", func(t *testing.T) {
		noCode := wrongValue()
		previous := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: trustlessRPC(), err: noCode}}})
		resolveBorrowed(previous, verifyOptions{})
		require.True(t, previous[0].checks[0].ranAtSibling)
		retry := borrowingPass(nodeUrlOutcome{url: siblingURL(), served: siblingURL(), err: ErrNotAskedHeldOff})
		resolveBorrowed(retry, verifyOptions{only: map[CheckID]struct{}{{Name: CheckConnect}: {}}, previous: previous})
		check := retry[0].checks[0]
		require.ErrorIs(t, check.err, noCode)
		require.False(t, check.ranAtSibling)
		admission, _ := admissionFrom(retry)
		require.True(t, admission.URLRefused(0))
		require.False(t, admission.URLRefusalRan(0), "counted in the pass that found it")
	})
}

// A check is taken only from a url that runs the same request on the same collection. A sibling on
// another internal path runs a check of the same name for another collection, and answers nothing
// for this url: the url is asked the check itself, or, already left to a sibling, gets no verdict.
func TestMethodCover_MatchesTheCollection(t *testing.T) {
	onPath := func(path string) VerificationContainer {
		v := trustlessRPC()
		v.InternalPath = path
		return v
	}
	cover := methodCover{own: []map[string]struct{}{
		nil,
		{verdictKey(onPath("/X")): {}},
		{verdictKey(onPath("/C/rpc")): {}},
	}}
	sibling, ok := cover.sibling(0, onPath("/C/rpc"))
	require.True(t, ok)
	require.Equal(t, 2, sibling, "the first url that runs the check on the same path, not the first that runs one of that name")
	_, ok = cover.sibling(0, onPath("/P"))
	require.False(t, ok, "no url runs the check on this path: the url is asked it")

	restricted := common.NodeUrl{Url: "http://restricted:8545", InternalPath: "/C/rpc", Methods: []string{"eth_call"}}
	otherPath := nodeUrlOutcome{url: siblingURL(), served: siblingURL(), checks: []checkOutcome{{verification: onPath("/X"), err: &VerificationFailure{Check: "trustless-rpc", Err: errors.New("missing trie node")}}}}
	outcomes := []nodeUrlOutcome{{url: restricted, served: restricted, borrowed: []borrowedCheck{{verification: onPath("/C/rpc"), method: "eth_getCode", sibling: 1}}}, otherPath}
	resolveBorrowed(outcomes, verifyOptions{})
	require.Empty(t, outcomes[0].checks, "the sibling's verdict on another path is not this url's")
	require.Len(t, outcomes[0].askItself, 1, "the url is asked the check itself")
}

// A retry keeps only the verdicts a url gave itself, and takes the borrowed ones afresh.
func TestOwnChecks_DropsBorrowedVerdicts(t *testing.T) {
	own := checkOutcome{verification: baseCollectionOnly("chain-id")}
	borrowed := checkOutcome{verification: trustlessRPC(), kept: true, checkedAt: "p/abc"}
	askedAfter := checkOutcome{verification: trustlessRPC(), askedAfter: true}
	require.Equal(t, []checkOutcome{own}, ownChecks([]checkOutcome{own, borrowed, askedAfter}))
}

// No url takes another url's verdict on its chain: a check that compares the node's answer with the
// spec's value, on every url, and refuses the url on another answer. The rest may be taken.
func TestChainIdentity(t *testing.T) {
	chainID := baseCollectionOnly("chain-id")
	chainID.Value, chainID.ParseDirective.ApiName = "0x1", "eth_chainId"
	warnOnly := chainID
	warnOnly.Severity = spectypes.ParseValue_Warning
	addonChainID := chainID
	addonChainID.Addon = "debug"
	addonChainIDFail := addonChainID
	addonChainIDFail.Severity = spectypes.ParseValue_Fail
	pruning := baseCollectionOnly("pruning")
	pruning.Value, pruning.LatestDistance = "", 128
	fetchHeight := baseCollectionOnly("pruning")
	fetchHeight.ParseDirective.FunctionTag = spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM
	for _, tc := range []struct {
		name         string
		verification VerificationContainer
		want         bool
	}{
		{"chain-id", chainID, true},
		{"chain-id on an add-on collection, Fail", addonChainIDFail, true},
		{"any valid answer", trustlessRPC(), false},
		{"a distance from the head", pruning, false},
		{"the archive extension's value", archiveOnBaseCollection(), false},
		{"a value a Warning check compares", warnOnly, false},
		{"an add-on check of no set severity, which refuses only its add-on", addonChainID, false},
		{"the height a GET_BLOCK_BY_NUM check fetches", fetchHeight, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, chainIdentity(tc.verification))
		})
	}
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

// A check asked outside a url's methods list, because no other url of the provider runs it, is read
// as the rulebook reads a boot check (Q156): the node not knowing the method fails only that
// method's route; a wrong value fails the url; anything else decided nothing.
func TestReadUnlisted(t *testing.T) {
	methodUnknown := answeredWith(common.RouterErrorNodeMethodNotFound, errors.New("the method eth_chainId does not exist/is not available"))
	for _, tc := range []struct {
		name string
		err  error
		want unlistedReading
	}{
		{"passed", nil, unlistedAsIs},
		{"another chain's id", failedFor(ReasonMismatch, errors.New("expected 0x1, got 0x89")), unlistedAsIs},
		{"refused credentials", failedFor(ReasonUnauthorized, errors.New("401")), unlistedAsIs},
		{"a 402, the refusal path's refusal", failedFor(ReasonRequestFailed, refusedBy(&NodeRefusal{Status: 402}, errors.New("402 Payment Required"))), unlistedAsIs},
		{"a gRPC PERMISSION_DENIED, the refusal path's refusal", failedFor(ReasonNodeError, refusedBy(&NodeRefusal{Status: 7}, errors.New("rpc error: code = PermissionDenied"))), unlistedAsIs},
		{"a head read the node refused", &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", refusedBy(&NodeRefusal{Status: 401}, errors.New("401")))}, unlistedAsIs},
		{"a check the spec cannot build", failedFor(ReasonSpec, errors.New("bad template")), unlistedAsIs},
		{"a rate limit", common.RateLimited(errors.New("slow down"), 0), unlistedAsIs},
		{"a check the deadline never started", errCheckNotRun, unlistedAsIs},
		{"-32601", failedFor(ReasonNodeError, methodUnknown), unlistedMethodUnknown},
		{"gRPC Unimplemented", failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeUnimplemented, errors.New("unknown service"))), unlistedMethodUnknown},
		{"a head read the node does not know", &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", methodUnknown)}, unlistedMethodUnknown},
		{"a method the node knows but refuses", failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeMethodNotSupported, errors.New("method not supported"))), unlistedUndecided},
		{"an HTTP 500", failedFor(ReasonRequestFailed, errors.New("500 Internal Server Error")), unlistedUndecided},
		{"a reply that is not the protocol's", failedFor(ReasonBadReply, errors.New("<html>")), unlistedUndecided},
		{"a timeout", &deadlineFailure{err: errors.New("i/o timeout")}, unlistedUndecided},
		{"a head read that failed otherwise", &VerificationFailure{Check: CheckLatestBlock, Err: errors.New("latest block unavailable: EOF")}, unlistedUndecided},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, readUnlisted(tc.err))
		})
	}
}

// settleUnlisted's readings, admitted: what each costs the url, whether it is a strike, and whether
// a retry runs it again.
func TestSettleUnlisted_AdmitsAsTheRulebookReadsABootCheck(t *testing.T) {
	restricted := common.NodeUrl{Url: "http://restricted:8545", Methods: []string{"eth_call"}}
	chainID := baseCollectionOnly("chain-id")
	chainID.ParseDirective.ApiName = "eth_chainId"
	admitted := func(t *testing.T, verification VerificationContainer, err error) (ProviderAdmission, checkOutcome) {
		t.Helper()
		checks := []checkOutcome{{verification: verification, err: err}}
		settleUnlisted(checks, map[string]string{verdictKey(verification): verification.ParseDirective.ApiName}, "p/restricted")
		admission, _ := admissionFrom([]nodeUrlOutcome{{url: restricted, served: restricted, checks: checks}})
		return admission, checks[0]
	}

	t.Run("the node does not know the method: the url keeps its listed methods", func(t *testing.T) {
		admission, check := admitted(t, trustlessRPC(), methodUnknown())
		require.False(t, admission.URLRefused(0))
		require.False(t, admission.URLHeld(0))
		require.Equal(t, []Warning{{Check: "trustless-rpc"}}, admission.Warnings(), "published, switching nothing off")
		require.Empty(t, admission.Retries(), "nothing to run again: the list keeps the method off the url")
		require.False(t, admission.URLRefusalRan(0))
		require.Contains(t, check.err.Error(), "costs this url nothing")

		// A retry that keeps the verdict reads it alike, and says so once.
		again := []checkOutcome{{verification: trustlessRPC(), err: check.err, kept: true}}
		settleUnlisted(again, map[string]string{verdictKey(trustlessRPC()): "eth_getCode"}, "p/restricted")
		require.Equal(t, spectypes.ParseValue_Warning, again[0].verification.Severity)
		require.Equal(t, check.err.Error(), again[0].err.Error())
	})

	t.Run("a node that does not know the chain's method is no warning: settleIdentity reads it", func(t *testing.T) {
		admission, check := admitted(t, chainID, methodUnknown())
		require.Equal(t, spectypes.ParseValue_Fail, EffectiveSeverity(check.verification))
		require.True(t, admission.URLRefused(0), "left alone, it refuses the url")
		require.Empty(t, admission.Warnings())
	})

	t.Run("a verdict that decided nothing holds the url as a route's last url", func(t *testing.T) {
		admission, check := admitted(t, chainID, failedFor(ReasonRequestFailed, errors.New("500 Internal Server Error")))
		require.True(t, check.undecided)
		require.False(t, admission.URLRefused(0), "never removed: a route is never left empty by a check that decided nothing")
		require.True(t, admission.URLHeld(0))
		require.False(t, admission.URLRefusalRan(0), "no strike")
		require.Equal(t, []CheckID{{Name: "chain-id"}}, admission.Retries(), "run again on the backoff")
		require.False(t, admission.AwaitsDefinition(), "no method definition settles it")
		require.Equal(t, []int{0}, admission.HeldUndecidedURLs(), "re-verification may leave it in rotation")
		released := admission.WithoutURLHolds(admission.HeldUndecidedURLs())
		require.False(t, released.URLHeld(0))
		require.True(t, admission.URLHeld(0), "the pass's own admission is not changed")
	})

	t.Run("a hold for want of a method definition is not one re-verification lifts", func(t *testing.T) {
		checks := []checkOutcome{{verification: chainID, err: failedFor(ReasonNodeError, fmt.Errorf("eth_chainId: %w", routersession.ErrNoMethodDescriptor))}}
		admission, _ := admissionFrom([]nodeUrlOutcome{{url: restricted, served: restricted, checks: checks}})
		require.True(t, admission.URLHeld(0))
		require.Empty(t, admission.HeldUndecidedURLs())
	})

	t.Run("an add-on check that decided nothing refuses only its add-on, as not run", func(t *testing.T) {
		admission, _ := admitted(t, archiveOnBaseCollection(), failedFor(ReasonBadReply, errors.New("<html>")))
		require.False(t, admission.URLRefused(0))
		require.False(t, admission.URLHeld(0))
		require.Equal(t, []RefusedService{{Service: "archive", Check: CheckNotRun}}, admission.Refused())
	})

	t.Run("a wrong chain id still refuses the url", func(t *testing.T) {
		admission, check := admitted(t, chainID, failedFor(ReasonMismatch, errors.New("expected 0x1, got 0x89")))
		require.False(t, check.undecided)
		require.True(t, admission.URLRefused(0))
		require.True(t, admission.URLRefusalRan(0))
	})

	t.Run("a check inside the list is read as it always was", func(t *testing.T) {
		checks := []checkOutcome{{verification: chainID, err: failedFor(ReasonRequestFailed, errors.New("500 Internal Server Error"))}}
		settleUnlisted(checks, nil, "p/restricted")
		admission, _ := admissionFrom([]nodeUrlOutcome{{url: restricted, served: restricted, checks: checks}})
		require.True(t, admission.URLRefused(0))
	})
}

// A url's own node answers for its chain: the chain's value passes, a wrong value refuses the url,
// an answer that decided nothing holds it. A node that answers only the listed methods cannot tell
// its chain: its check passes when another url of the provider entry passed it itself (one entry,
// one node), and refuses the url otherwise (settleIdentity).
func TestSettleIdentity(t *testing.T) {
	restricted := common.NodeUrl{Url: "http://restricted:8545", Methods: []string{"eth_call"}}
	pass := func(own error, siblings ...nodeUrlOutcome) (ProviderAdmission, checkOutcome) {
		t.Helper()
		outcomes := append([]nodeUrlOutcome{{
			url: restricted, served: restricted, provider: "p",
			checks:   []checkOutcome{{verification: chainCheck(), err: own}},
			unlisted: map[string]string{verdictKey(chainCheck()): "eth_chainId"},
		}}, siblings...)
		settleIdentity(outcomes)
		for index := range outcomes {
			settleUnlisted(outcomes[index].checks, outcomes[index].unlisted, outcomes[index].logName())
		}
		admission, _ := admissionFrom(outcomes)
		return admission, outcomes[0].checks[0]
	}
	sibling := func(checks ...checkOutcome) nodeUrlOutcome {
		return nodeUrlOutcome{url: siblingURL(), served: siblingURL(), provider: "p", checks: checks}
	}
	passedChain := sibling(checkOutcome{verification: chainCheck()})

	t.Run("the url's node answers the chain's value: passed", func(t *testing.T) {
		admission, check := pass(nil, sibling(checkOutcome{verification: chainCheck(), err: failedFor(ReasonMismatch, errors.New("expected 0x1, got 0x89"))}))
		require.NoError(t, check.err)
		require.Empty(t, check.checkedAt, "the url's own verdict")
		require.False(t, admission.URLRefused(0))
	})

	t.Run("the url's node answers another chain's value: refused, whatever its sibling answers", func(t *testing.T) {
		admission, check := pass(failedFor(ReasonMismatch, errors.New("expected 0x1, got 0x89")), passedChain)
		require.Empty(t, check.checkedAt)
		require.True(t, admission.URLRefused(0))
		require.False(t, admission.URLRefused(1))
	})

	t.Run("the url's node does not know the method, and its sibling passed the check: passed at the sibling", func(t *testing.T) {
		admission, check := pass(methodUnknown(), passedChain)
		require.NoError(t, check.err)
		require.Equal(t, metrics.NodeLogName("p", siblingURL().Url), check.checkedAt, "the sibling's verdict")
		require.False(t, admission.URLRefused(0))
		require.False(t, admission.URLHeld(0))
		require.Empty(t, admission.Warnings(), "the chain is confirmed: nothing to publish")
	})

	t.Run("the url's node does not know the method, and no sibling passed the check: refused", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			siblings []nodeUrlOutcome
		}{
			{"a lone url", nil},
			{"the sibling on another chain", []nodeUrlOutcome{sibling(checkOutcome{verification: chainCheck(), err: failedFor(ReasonMismatch, errors.New("expected 0x1, got 0x89"))})}},
			{"the sibling's check decided nothing", []nodeUrlOutcome{sibling(checkOutcome{verification: chainCheck(), err: failedFor(ReasonRequestFailed, errors.New("503 Service Unavailable"))})}},
			{"the sibling could not be dialed", []nodeUrlOutcome{{url: siblingURL(), served: siblingURL(), err: &VerificationFailure{Check: CheckConnect, Err: errors.New("connect: refused")}}}},
			{"the sibling's node does not know the method either", []nodeUrlOutcome{{
				url: siblingURL(), served: siblingURL(), provider: "p",
				checks:   []checkOutcome{{verification: chainCheck(), err: methodUnknown()}},
				unlisted: map[string]string{verdictKey(chainCheck()): "eth_chainId"},
			}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				admission, check := pass(methodUnknown(), tc.siblings...)
				require.Empty(t, check.checkedAt)
				require.ErrorContains(t, check.err, "its chain cannot be verified")
				require.True(t, nodeSaysMethodUnknown(check.err), "the node's own answer is kept beneath")
				require.True(t, admission.URLRefused(0), "refused, as before methods lists restricted the router's checks")
				require.True(t, admission.URLRefusalRan(0))
				require.Empty(t, admission.Warnings())
			})
		}
	})

	t.Run("the url's node answer decided nothing: held, whatever its sibling answers", func(t *testing.T) {
		admission, check := pass(failedFor(ReasonRequestFailed, errors.New("503 Service Unavailable")), passedChain)
		require.True(t, check.undecided)
		require.False(t, admission.URLRefused(0))
		require.True(t, admission.URLHeld(0))
	})

	t.Run("a chain check inside the url's list is read as it always was", func(t *testing.T) {
		outcomes := []nodeUrlOutcome{{url: restricted, served: restricted, checks: []checkOutcome{{verification: chainCheck(), err: methodUnknown()}}}, passedChain}
		settleIdentity(outcomes)
		admission, _ := admissionFrom(outcomes)
		require.True(t, admission.URLRefused(0))
	})
}
