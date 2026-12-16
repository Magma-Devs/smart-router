package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A check passes on the node's answer with the spec's value, and fails on another value or on the
// node saying it does not know the method. Any other reply decided nothing about the node, and the
// url keeps its rotation state (rulebook Part I, R-Q "Checks", Q156). At boot such a url is held:
// admitted, but asked only as a route's last url, and its checks are retried on the backoff. A
// gateway's 521 for a node that is down used to refuse the url like a wrong chain id (MAG-6424).
func TestValidate_ACheckThatDecidedNothingHoldsTheURL(t *testing.T) {
	url := common.NodeUrl{Url: "http://127.0.0.1:1"}
	for _, tc := range []struct {
		name string
		cf   func(t *testing.T) *ChainFetcher
	}{
		{"a gateway answers 521", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithRouterErr(t, &routersession.HTTPStatusError{StatusCode: 521, Body: []byte("error code: 521")})
		}},
		{"a gateway answers 503", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithRouterErr(t, &routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable})
		}},
		{"the request times out", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithRouterErr(t, fmt.Errorf("Post \"http://127.0.0.1:1\": %w", context.DeadlineExceeded))
		}},
		{"the connection is refused", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithRouterErr(t, errors.New("dial tcp 127.0.0.1:1: connect: connection refused"))
		}},
		{"the body is not the protocol's", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithReply(t, "<html><body>521: Web server is down</body></html>")
		}},
		{"the node answers the chain-id check with a caller's error (C2)", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithReply(t, `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: json: cannot unmarshal"}}`)
		}},
		{"the node answers with an internal error", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithReply(t, `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cf := tc.cf(t)
			cf.endpoint.NodeUrls = []common.NodeUrl{url}
			admission, err := cf.ValidateCollections(context.Background())
			require.NoError(t, err, "nothing refuses the url")
			require.False(t, admission.URLRefused(0), "%v", admission.URLRefusal(0))
			require.True(t, admission.URLHeld(0), "held, as a route's last url, until a check passes")
			require.Equal(t, []int{0}, admission.HeldUndecidedURLs(), "held for checks that decided nothing")
			require.False(t, admission.URLRefusalRan(0), "no strike")
			require.False(t, admission.RefusalRan())
			require.False(t, admission.AwaitsDefinition(), "retried on the backoff, not when a definition arrives")
			require.Contains(t, admission.Retries(), CheckID{Name: "chain-id"}, "the check is run again")
			require.True(t, admission.DecidedNothing(), "the pass decided nothing about the provider")
		})
	}
}

// The node's own answer still decides (Q156): another chain's id fails the check, and so does the
// node saying it does not know the method. A refusal of the router (401, C6) is read as before: the
// refusal path owns it (ticket 6269).
func TestValidate_TheNodesAnswerStillRefusesTheURL(t *testing.T) {
	url := common.NodeUrl{Url: "http://127.0.0.1:1"}
	for _, tc := range []struct {
		name string
		cf   func(t *testing.T) *ChainFetcher
	}{
		{"another chain's id", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithReply(t, `{"jsonrpc":"2.0","id":1,"result":"0x89"}`)
		}},
		{"the node does not know the method", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithReply(t, `{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"the method eth_chainId does not exist/is not available"}}`)
		}},
		{"the node refuses the router's credentials", func(t *testing.T) *ChainFetcher {
			return newEthChainFetcherWithRouterErr(t, &routersession.HTTPStatusError{StatusCode: http.StatusUnauthorized})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cf := tc.cf(t)
			cf.endpoint.NodeUrls = []common.NodeUrl{url}
			admission, err := cf.ValidateCollections(context.Background())
			require.Error(t, err, "the provider's only url is refused")
			require.True(t, admission.URLRefused(0))
			require.True(t, admission.URLRefusalRan(0), "a strike")
			require.False(t, admission.URLHeld(0))
			require.False(t, admission.DecidedNothing())
		})
	}
}

// decidedNothing is the rulebook's reading of a failed check (Q156), one verdict at a time.
func TestDecidedNothing(t *testing.T) {
	cause := errors.New("cause")
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"a 5xx with no reply the registry reads", failedFor(ReasonRequestFailed, cause), true},
		{"a C5 row", failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeServiceUnavailable, cause)), true},
		{"an unknown reply", failedFor(ReasonNodeError, answeredWith(common.RouterErrorUnknown, cause)), true},
		{"a C3 other than method-unknown", failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeMethodNotSupported, cause)), true},
		{"a check the deadline cut off once it ran", &deadlineFailure{err: failedFor(ReasonRequestFailed, cause)}, true},
		{"a failed head read", &VerificationFailure{Check: CheckLatestBlock, Err: cause}, true},
		{"a body that is not the protocol's", failedFor(ReasonBadReply, &notProtocolShape{err: cause}), true},

		{"no failure", nil, false},
		{"another value", failedFor(ReasonMismatch, cause), false},
		{"another value, found as the deadline passed", &deadlineFailure{err: failedFor(ReasonMismatch, cause)}, false},
		{"a reply in the protocol's shape with no value", failedFor(ReasonBadReply, cause), false},
		{"the node does not know the method", failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeMethodNotFound, cause)), false},
		{"a gRPC node's reflection does not describe the method", failedFor(ReasonRequestFailed, fmt.Errorf("send: %w", &undescribedMethod{err: errMethodNotDescribed})), false},
		{"the node does not hold the data", failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeDataNotHeld, cause)), false},
		{"the node refuses the router", failedFor(ReasonRequestFailed, answeredWith(common.RouterErrorNodeAccessDenied, cause)), false},
		{"a 401 or 403", failedFor(ReasonUnauthorized, cause), false},
		{"a check the spec cannot build", failedFor(ReasonSpec, cause), false},
		{"a rate limit, read by its own rule", fmt.Errorf("verify: %w", common.StatusCodeError429), false},
		{"a check the deadline never started, read by its own rule", errCheckNotRun, false},
		{"a check no method definition let run, read by its own rule", fmt.Errorf("verify: %w", routersession.ErrNoMethodDescriptor), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, decidedNothing(tc.err))
		})
	}
}

// An add-on check that decided nothing refuses its service on the url at boot, as not run, and a
// re-verification keeps the service as the last admission had it (Q156): admitted when it was,
// refused for its old cause when it was. A failure of the service that decided something still
// refuses it.
func TestProviderAdmission_WithUndecidedServicesOf(t *testing.T) {
	archiveURL := common.NodeUrl{Url: "https://node.example", Addons: []string{"archive"}}
	gatewayDown := failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeServiceUnavailable, errors.New("503")))
	pruned := failedFor(ReasonMismatch, errors.New("pruned: no state at block 0x0"))
	second := archiveOnBaseCollection()
	second.Name = "archive-second"
	pass := func(checks ...checkOutcome) ProviderAdmission {
		checks = append([]checkOutcome{{verification: baseCollectionOnly("chain-id")}}, checks...)
		settleInconclusive(checks, nil, "test")
		admission, err := admissionFrom([]nodeUrlOutcome{{url: archiveURL, served: archiveURL, checks: checks}})
		require.NoError(t, err)
		return admission
	}
	servesArchive := func(admission ProviderAdmission) bool {
		services, keep := admission.AdmittedServices(archiveURL)
		require.True(t, keep)
		return len(services) == 1 && services[0] == "archive"
	}

	undecided := pass(checkOutcome{verification: archiveOnBaseCollection(), err: gatewayDown})
	require.False(t, servesArchive(undecided), "boot refuses the service until its check passes")
	require.Equal(t, []RefusedService{{Service: "archive", Check: CheckNotRun}}, undecided.Refused(), "as not run")
	require.False(t, undecided.URLHeld(0), "base traffic stays in rotation")
	require.False(t, undecided.RefusalRan(), "no strike")

	admitted := pass(checkOutcome{verification: archiveOnBaseCollection()})
	require.True(t, servesArchive(undecided.WithUndecidedServicesOf(admitted)), "a service in rotation stays in rotation")

	refused := pass(checkOutcome{verification: archiveOnBaseCollection(), err: pruned})
	kept := undecided.WithUndecidedServicesOf(refused)
	require.False(t, servesArchive(kept), "a refused service stays refused")
	require.Equal(t, []RefusedService{{Service: "archive", Check: "pruning"}}, kept.Refused(), "for its old cause")

	decided := pass(checkOutcome{verification: archiveOnBaseCollection(), err: gatewayDown}, checkOutcome{verification: second, err: pruned})
	require.False(t, servesArchive(decided.WithUndecidedServicesOf(admitted)), "a check of the service that failed decides")
}
