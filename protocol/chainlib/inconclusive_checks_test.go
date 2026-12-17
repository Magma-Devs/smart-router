package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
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

// decidedNothing is the rulebook's reading of a failed check (Q156), one verdict at a time. A
// data-scope reply is the node's answer only to a check that asks for data, and only to its own
// request: to a chain-id check, or as the head read a pruning check needed, it is a C3 that is not
// method-unknown, and decided nothing. A REST node that answers 404 to every path, which the REST
// status table reads as data not held, used to fail every check it was asked (MAG-6424).
func TestDecidedNothing(t *testing.T) {
	cause := errors.New("cause")
	notHeld := failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeDataNotHeld, cause))
	chainID := VerificationContainer{Name: "chain-id", Value: "cosmoshub-4", ParseDirective: spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_VERIFICATION}}
	pruning := VerificationContainer{Name: "pruning", LatestDistance: 14400, ParseDirective: spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM}}
	for _, tc := range []struct {
		name  string
		check VerificationContainer
		err   error
		want  bool
	}{
		{"a 5xx with no reply the registry reads", VerificationContainer{}, failedFor(ReasonRequestFailed, cause), true},
		{"a C5 row", VerificationContainer{}, failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeServiceUnavailable, cause)), true},
		{"an unknown reply", VerificationContainer{}, failedFor(ReasonNodeError, answeredWith(common.RouterErrorUnknown, cause)), true},
		{"a C3 other than method-unknown", VerificationContainer{}, failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeMethodNotSupported, cause)), true},
		{"a check the deadline cut off once it ran", VerificationContainer{}, &deadlineFailure{err: failedFor(ReasonRequestFailed, cause)}, true},
		{"a failed head read", VerificationContainer{}, &VerificationFailure{Check: CheckLatestBlock, Err: cause}, true},
		{"a body that is not the protocol's", VerificationContainer{}, failedFor(ReasonBadReply, &notProtocolShape{err: cause}), true},
		{"a data-scope reply to a check that asks for no data (a REST 404 to chain-id)", chainID, notHeld, true},
		{"a data-scope reply to the head read a pruning check needed", pruning, &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", answeredWith(common.RouterErrorNodeDataNotHeld, cause))}, true},

		{"no failure", VerificationContainer{}, nil, false},
		{"another value", VerificationContainer{}, failedFor(ReasonMismatch, cause), false},
		{"another value, found as the deadline passed", VerificationContainer{}, &deadlineFailure{err: failedFor(ReasonMismatch, cause)}, false},
		{"a reply in the protocol's shape with no value", VerificationContainer{}, failedFor(ReasonBadReply, cause), false},
		{"the node does not know the method", VerificationContainer{}, failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeMethodNotFound, cause)), false},
		{"a gRPC node's reflection does not describe the method", VerificationContainer{}, failedFor(ReasonRequestFailed, fmt.Errorf("send: %w", &undescribedMethod{err: errMethodNotDescribed})), false},
		{"the node does not hold the block a pruning check asks for", pruning, notHeld, false},
		{"nor the earliest block a pruning check asks for", VerificationContainer{Name: "pruning", LatestDistance: 128, ParseDirective: spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_GET_EARLIEST_BLOCK}}, notHeld, false},
		{"nor the block an archive check asks for", VerificationContainer{Name: "pruning", Value: "0x0", VerificationKey: VerificationKey{Extension: "archive"}, ParseDirective: spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_VERIFICATION}}, notHeld, false},
		{"nor a block a check asks for by its number", VerificationContainer{Name: "block", Value: "1", ParseDirective: spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM}}, notHeld, false},
		{"the node refuses the router", VerificationContainer{}, refusedBy(&NodeRefusal{Status: http.StatusForbidden}, failedFor(ReasonRequestFailed, answeredWith(common.RouterErrorNodeAccessDenied, cause))), false},
		{"an access-denied verdict with no refusal status (a REST 407)", VerificationContainer{}, failedFor(ReasonNodeError, answeredWith(common.RouterErrorNodeAccessDenied, cause)), true},
		{"a 401 or 403", VerificationContainer{}, failedFor(ReasonUnauthorized, cause), false},
		{"a check the spec cannot build", VerificationContainer{}, failedFor(ReasonSpec, cause), false},
		{"a rate limit, read by its own rule", VerificationContainer{}, fmt.Errorf("verify: %w", common.StatusCodeError429), false},
		{"a check the deadline never started, read by its own rule", VerificationContainer{}, errCheckNotRun, false},
		{"a check no method definition let run, read by its own rule", VerificationContainer{}, fmt.Errorf("verify: %w", routersession.ErrNoMethodDescriptor), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, decidedNothing(tc.check, tc.err))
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
		settleInconclusive(checks, nil)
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

// A refusal of the router is never a check that decided nothing (MAG-6424). Whatever the refusal path
// reads as one (NodeRefusal: HTTP 401, 402 or 403, gRPC 7 or 16, a gateway's 401, 402 or 403 inside a
// gRPC status), met by the check or by the head read the check needed, decides the check: the url is
// refused, as the path expects of a check's refusal (ticket 6269), and never held. Each error is
// marked as verifyVia and the head read mark it. A 402 and a gRPC refusal carry no reason of their
// own that says so: read by its reason alone, each would decide nothing.
func TestDecidedNothing_ARefusalOfTheRouterDecides(t *testing.T) {
	gateway := func(statusCode int) error {
		return status.Error(codes.Unavailable, fmt.Sprintf("unexpected HTTP status code received from server: %d (%s); transport: received unexpected content-type \"text/html\"", statusCode, http.StatusText(statusCode)))
	}
	for _, tc := range []struct {
		name   string
		raw    error
		reason string
	}{
		{"an HTTP 401", &routersession.HTTPStatusError{StatusCode: http.StatusUnauthorized}, ReasonUnauthorized},
		{"an HTTP 402", &routersession.HTTPStatusError{StatusCode: http.StatusPaymentRequired, Body: []byte(`{"message":"plan expired"}`)}, ReasonRequestFailed},
		{"an HTTP 403", &routersession.HTTPStatusError{StatusCode: http.StatusForbidden}, ReasonUnauthorized},
		{"a gRPC PERMISSION_DENIED", status.Error(codes.PermissionDenied, "plan does not include this method"), ReasonNodeError},
		{"a gRPC UNAUTHENTICATED", status.Error(codes.Unauthenticated, "invalid api key"), ReasonNodeError},
		{"a gateway's 402 inside a gRPC status", gateway(http.StatusPaymentRequired), ReasonRequestFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := sendRefusal(tc.raw)
			require.NotNil(t, refusal, "the refusal path reads it as a refusal of the router")
			check := failedFor(tc.reason, refusedBy(refusal, tc.raw))
			require.False(t, decidedNothing(VerificationContainer{}, check), "the check's refusal decides it")
			head := &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", refusedBy(refusal, tc.raw))}
			require.False(t, decidedNothing(VerificationContainer{}, head), "so does the refusal of the head read the check needed")
		})
	}
}

// A boot check or a re-verification whose request the node refused (401, 402 or 403) still refuses
// the url, never holds it, and the pass lists the url for the refusal path as one the check left out
// for the refusal itself (RouterRefusals: Refused, not Undecided), the reading under which the path
// keeps the provider's episode open (ticket 6269). A 402 is no reason of the check's own.
func TestValidate_ARefusalOfTheRouterStillRefusesTheURL(t *testing.T) {
	url := common.NodeUrl{Url: "http://127.0.0.1:1"}
	for _, statusCode := range []int{http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden} {
		t.Run(http.StatusText(statusCode), func(t *testing.T) {
			cf := newEthChainFetcherWithRouterErr(t, &routersession.HTTPStatusError{StatusCode: statusCode})
			cf.endpoint.NodeUrls = []common.NodeUrl{url}
			admission, err := cf.ValidateCollections(context.Background())
			require.Error(t, err, "the provider's only url is refused")
			if failed, ok := FailedPass(err); ok {
				admission = failed
			}
			require.True(t, admission.URLRefused(0))
			require.False(t, admission.URLHeld(0), "never held as a check that decided nothing")
			require.False(t, admission.DecidedNothing())
			asked := admission.RouterRefusals()
			require.Len(t, asked, 1)
			require.True(t, asked[0].Refused, "left out by the check for the refusal itself")
			require.False(t, asked[0].Undecided)
			require.NotNil(t, asked[0].Refusal)
			require.Equal(t, statusCode, asked[0].Refusal.Status)
		})
	}
}

// permissionDeniedBlockService refuses every GetLatestBlock as a node whose plan leaves the method
// out does.
type permissionDeniedBlockService struct{}

func (permissionDeniedBlockService) GetLatestBlock(context.Context, *dynamicpb.Message) (*dynamicpb.Message, error) {
	return nil, status.Error(codes.PermissionDenied, "plan does not include this method")
}

// A gRPC node that answers a check PERMISSION_DENIED or UNAUTHENTICATED refused the router: the check
// is decided, never read as one that decided nothing, though its reason (node_error) alone would read
// so, and so is a check whose head read the node refused (MAG-6424, ticket 6269).
func TestGrpcCheck_ARefusalOfTheRouterDecides(t *testing.T) {
	fixture.UseMockLogLevel()
	for _, tc := range []struct {
		name    string
		service any
		code    codes.Code
	}{
		{"PERMISSION_DENIED", permissionDeniedBlockService{}, codes.PermissionDenied},
		{"UNAUTHENTICATED", unauthenticatedBlockService{}, codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			spec, err := specutils.GetSpecFromLocalDirs([]string{"../../testdata/specs/"}, "GRPCTEST")
			require.NoError(t, err)
			chainParser, err := NewChainParser(spectypes.APIInterfaceGrpc)
			require.NoError(t, err)
			chainParser.SetSpec(spec)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			srv := grpc.NewServer()
			srv.RegisterService(&fixture.BlockServiceDesc, tc.service)
			reflection.Register(srv)
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			endpoint := &routersession.RPCProviderEndpoint{
				ChainID: "GRPCTEST", ApiInterface: spectypes.APIInterfaceGrpc, NodeUrls: []common.NodeUrl{{Url: lis.Addr().String()}},
			}
			chainRouter, err := GetChainRouter(ctx, 1, endpoint, chainParser)
			require.NoError(t, err)
			chainFetcher := NewChainFetcher(ctx, &ChainFetcherOptions{ChainRouter: chainRouter, ChainParser: chainParser, Endpoint: endpoint})
			parsing, apiCollection, ok := chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCKNUM)
			require.True(t, ok)
			directive := *parsing
			directive.FunctionTag = spectypes.FUNCTION_TAG_VERIFICATION
			verification := VerificationContainer{ConnectionType: apiCollection.CollectionData.Type, Name: "chain-id", ParseDirective: directive, Value: "expected-chain"}

			verifyErr := chainFetcher.verifyVia(ctx, chainRouter, chainParser, verification, 0)
			require.Error(t, verifyErr)
			require.NotNil(t, RefusalOf(verifyErr))
			require.Equal(t, int(tc.code), RefusalOf(verifyErr).Status)
			require.Equal(t, ReasonNodeError, FailureReason(verifyErr), "a reason that, alone, reads as undecided")
			require.False(t, inconclusiveCheck(verification, verifyErr), "the check's refusal decides it: the url is refused, never held")

			_, headErr := chainFetcher.FetchLatestBlockNum(ctx)
			require.NotNil(t, RefusalOf(headErr))
			needsHead := &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", headErr)}
			require.False(t, inconclusiveCheck(verification, needsHead), "so does the refused head read a check needed")
		})
	}
}

// A url whose node answers its checks 503 is held for checks that decided nothing, and a real pass lists
// it for the refusal path as Undecided, neither Refused nor carrying a refusal (RouterRefusals): the
// reading under which the path leaves the url's refusal episode as it was, unanswered (MAG-6424, ticket
// 6269).
func TestValidate_A503ListsTheURLUndecidedForTheRefusalPath(t *testing.T) {
	cf := newEthChainFetcherWithRouterErr(t, &routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable})
	cf.endpoint.NodeUrls = []common.NodeUrl{{Url: "http://127.0.0.1:1"}}
	admission, err := cf.ValidateCollections(context.Background())
	if failed, ok := FailedPass(err); ok {
		admission = failed
	}
	require.True(t, admission.URLHeldUndecided(0), "setup: held for checks that decided nothing (%v)", err)
	asked := admission.RouterRefusals()
	require.Len(t, asked, 1)
	require.True(t, asked[0].Undecided, "listed as held for checks that decided nothing")
	require.False(t, asked[0].Refused)
	require.Nil(t, asked[0].Refusal, "a 503 is no refusal of the router")
}

// A head read the spec gives the router no way to build (no GET_BLOCKNUM for the add-on asked) is the
// spec's failure, not the node's: its reason is the spec's, so a check that needed the head decided
// something and is never read as one that decided nothing (MAG-6424), and a check asked of a url whose
// methods list leaves its method out reads it as is. The check is still named for the head it could
// not read.
func TestFetchLatestBlock_AHeadReadTheSpecCannotBuildIsTheSpecs(t *testing.T) {
	cf := newEthChainFetcherWithRouterErr(t, nil)
	_, err := cf.fetchLatestBlockNumVia(context.Background(), nil, cf.chainParser, []string{"no-such-addon"}, "", false)
	require.ErrorContains(t, err, "tag function not found")
	require.Equal(t, ReasonSpec, checkReason(err))
	head := &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", err)}
	require.False(t, decidedNothing(VerificationContainer{}, head), "the spec's failure decides the check")
	require.Equal(t, ReasonNoLatestBlock, FailureReason(head), "named for the head it could not read")
	require.Equal(t, unlistedAsIs, readUnlisted(head))
}

// statusReplyRouter answers every SendNodeMsg with one HTTP status and body, as the REST proxy hands a
// node's reply on: a 5xx other than a 504, and a 408, reach the check as a reply, not as an error.
type statusReplyRouter struct {
	status int
	body   string
}

func (r statusReplyRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	return &RelayReplyWrapper{StatusCode: r.status, RelayReply: &pairingtypes.RelayReply{Data: []byte(r.body)}}, common.NodeUrl{Url: "http://127.0.0.1:1"}, "", nil
}

func (r statusReplyRouter) ExtensionsSupported(internalPath string, extensions []string) bool {
	return true
}

// A gRPC gateway's error reply carries the gRPC code in its body, and COSMOSSDK's simulate check reads
// that code: it passes on the 400 {"code":3} the node gives the invalid transaction it sends. A 5xx or
// a 408 is the node or its gateway failing (C5): the code in its body is no answer to the check, which
// decided nothing (Q156), and the url is held. It used to read as a wrong value: a strike. So is the
// code in a 404's body, which says the path is not here: a C3 that is not method-unknown, to a check
// that asks for no data. Another code on a 400 is still the node's answer.
func TestValidate_AGatewaysErrorStatusIsNoAnswerToACheckThatReadsErrorBodies(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		undecided bool
	}{
		{"503 UNAVAILABLE", http.StatusServiceUnavailable, `{"code":14,"message":"connection refused","details":[]}`, true},
		{"500 INTERNAL", http.StatusInternalServerError, `{"code":13,"message":"internal","details":[]}`, true},
		{"408", http.StatusRequestTimeout, `{"code":4,"message":"timeout","details":[]}`, true},
		{"404 NOT_FOUND: the gateway does not route the path", http.StatusNotFound, restNotFound, true},
		{"400 with another code: the node's answer", http.StatusBadRequest, `{"code":5,"message":"not found","details":[]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainParser, err := NewChainParser(spectypes.APIInterfaceRest)
			require.NoError(t, err)
			chainParser.SetSpec(spec)
			cf := &ChainFetcher{
				endpoint:    &routersession.RPCProviderEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: "http://127.0.0.1:1"}}},
				chainRouter: statusReplyRouter{status: tc.status, body: tc.body},
				chainParser: chainParser,
			}
			admission, _ := cf.ValidateCollections(context.Background())
			require.Len(t, admission.pass, 1)
			index := slices.IndexFunc(admission.pass[0].checks, func(check checkOutcome) bool { return check.verification.Name == "simulate" })
			require.GreaterOrEqual(t, index, 0, "COSMOSHUB runs simulate")
			simulate := admission.pass[0].checks[index]
			require.Error(t, simulate.err)
			require.Equal(t, tc.undecided, decidedNothing(simulate.verification, simulate.err), "%v", simulate.err)
			require.Equal(t, tc.undecided, simulate.undecided)
			require.Equal(t, !tc.undecided, admission.URLRefused(0), "%v", admission.URLRefusal(0))
			require.Equal(t, tc.undecided, admission.URLHeld(0))
		})
	}
}

// headOnlyRouter answers a REST head read (GET_BLOCKNUM) with a block at height, and every other
// request 404 with a gRPC gateway's NotFound body, which the REST status table reads as data not held.
// With no height it answers the head read 404 too: a node behind a wrong path.
type headOnlyRouter struct{ height string }

const restNotFound = `{"code":5,"message":"Not Found","details":[]}`

func (r headOnlyRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	url := common.NodeUrl{Url: "http://127.0.0.1:1"}
	if r.height != "" && chainMessage.GetParseDirective() != nil && chainMessage.GetParseDirective().FunctionTag == spectypes.FUNCTION_TAG_GET_BLOCKNUM {
		return &RelayReplyWrapper{StatusCode: http.StatusOK, RelayReply: &pairingtypes.RelayReply{Data: []byte(`{"block":{"header":{"height":"` + r.height + `"}}}`)}}, url, "", nil
	}
	return &RelayReplyWrapper{StatusCode: http.StatusNotFound, RelayReply: &pairingtypes.RelayReply{Data: []byte(restNotFound)}}, url, "", nil
}

func (r headOnlyRouter) ExtensionsSupported(internalPath string, extensions []string) bool {
	return true
}

// A Cosmos REST node behind a wrong path answers every request 404 with the gateway's NotFound body,
// which the REST status table reads as data not held (a data-scope C3). The node holds no less data
// than another: it answers none of the check's paths. Only a check that asks for data reads that reply
// as its answer, and only to its own request (notHeldAnswer), so every check decided nothing: chain-id,
// the gas price and simulate were answered 404, and so was the head read pruning needed. The url is
// held, not refused (Q156). It used to be refused, and a re-verification counted it a strike. A node
// that serves its head but answers 404 for the block 14400 below it has answered pruning: it does not
// hold the block, and the url is refused on that check alone.
func TestValidate_ARestNodeThatAnswers404ToEveryPathIsHeld(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	validate := func(t *testing.T, router headOnlyRouter) ProviderAdmission {
		chainParser, err := NewChainParser(spectypes.APIInterfaceRest)
		require.NoError(t, err)
		chainParser.SetSpec(spec)
		cf := &ChainFetcher{
			endpoint:    &routersession.RPCProviderEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: "http://127.0.0.1:1"}}},
			chainRouter: router,
			chainParser: chainParser,
		}
		admission, _ := cf.ValidateCollections(context.Background())
		require.Len(t, admission.pass, 1)
		return admission
	}
	t.Run("404 to every path", func(t *testing.T) {
		admission := validate(t, headOnlyRouter{})
		var dataScope int
		for _, check := range admission.pass[0].checks {
			require.Error(t, check.err, "%s", check.verification.Name)
			if verdict := answerVerdict(check.err); verdict != nil && verdict.SubCategory.IsDataScope() {
				dataScope++
			}
			if EffectiveSeverity(check.verification) != spectypes.ParseValue_Warning {
				require.True(t, check.undecided, "%s decided nothing: %v", check.verification.Name, check.err)
			}
		}
		require.NotZero(t, dataScope, "the registry reads the 404 as data not held")
		require.False(t, admission.URLRefused(0), "%v", admission.URLRefusal(0))
		require.True(t, admission.URLHeld(0))
	})
	t.Run("404 to the block pruning asks for", func(t *testing.T) {
		admission := validate(t, headOnlyRouter{height: "20000000"})
		index := slices.IndexFunc(admission.pass[0].checks, func(check checkOutcome) bool { return check.verification.Name == "pruning" })
		require.GreaterOrEqual(t, index, 0, "COSMOSHUB runs pruning")
		pruning := admission.pass[0].checks[index]
		require.True(t, notHeldAnswer(pruning.verification, pruning.err), "the node's answer to pruning: %v", pruning.err)
		require.False(t, pruning.undecided)
		require.True(t, admission.URLRefused(0), "refused on pruning's answer")
		require.True(t, admission.URLRefusalRan(0), "a strike")
	})
}

// A refusal of the router is read by its status alone (C6, R-0.2), as the refusal path and
// readUnlisted read it. A REST 407, which the registry reads as access denied, carries no such
// status: an error reply that is not method-unknown, so the check decided nothing and the url is
// held (Q156), as a JSON-RPC 407 already was and as readUnlisted reads it. It used to refuse the url,
// a strike, outside the refusal path.
func TestValidate_AnAccessDeniedReplyWithNoRefusalStatusHoldsTheURL(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	chainParser, err := NewChainParser(spectypes.APIInterfaceRest)
	require.NoError(t, err)
	chainParser.SetSpec(spec)
	cf := &ChainFetcher{
		endpoint:    &routersession.RPCProviderEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: "http://127.0.0.1:1"}}},
		chainRouter: statusReplyRouter{status: http.StatusProxyAuthRequired, body: `{"message":"proxy authentication required"}`},
		chainParser: chainParser,
	}
	admission, _ := cf.ValidateCollections(context.Background())
	require.Len(t, admission.pass, 1)
	for _, check := range admission.pass[0].checks {
		require.Nil(t, RefusalOf(check.err), "%s: no refusal status", check.verification.Name)
		require.Equal(t, common.RouterErrorNodeAccessDenied, answerVerdict(check.err), "%s: the registry reads access denied", check.verification.Name)
		require.True(t, decidedNothing(check.verification, check.err), "%s", check.verification.Name)
		require.Equal(t, unlistedUndecided, readUnlisted(check.err), "%s: the same reading outside a methods list", check.verification.Name)
	}
	require.False(t, admission.URLRefused(0), "%v", admission.URLRefusal(0))
	require.True(t, admission.URLHeld(0))
}

// xrplCheckSpec is an XRP Ledger spec with its chain-id and pruning checks, as the XRP spec has them.
const xrplCheckSpec = `{"proposal":{"specs":[
{"index":"XRP","name":"Ripple Mainnet","enabled":true,"block_distance_for_finalized_data":4,"blocks_in_finalization_proof":3,"average_block_time":4000,"allowed_block_lag_for_qos_sync":3,"imports":[],
 "api_collections":[{"enabled":true,"collection_data":{"api_interface":"jsonrpc","internal_path":"","type":"POST","add_on":""},
  "apis":[
   {"name":"ledger","block_parsing":{"parser_arg":["0","ledger_index"],"parser_func":"PARSE_CANONICAL","default_value":"validated"},"compute_units":20,"enabled":true,"category":{"deterministic":true,"stateful":0}},
   {"name":"server_info","block_parsing":{"parser_arg":[""],"parser_func":"EMPTY"},"compute_units":10,"enabled":true,"category":{"deterministic":false,"stateful":0}}],
  "parse_directives":[
   {"function_tag":"GET_BLOCK_BY_NUM","function_template":"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ledger\",\"params\":[{\"ledger_index\":\"%d\",\"transactions\":false}]}","result_parsing":{"parser_arg":["0","ledger","ledger_hash"],"parser_func":"PARSE_CANONICAL"},"api_name":"ledger"},
   {"function_tag":"GET_BLOCKNUM","function_template":"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ledger\",\"params\":[{\"ledger_index\":\"validated\",\"transactions\":false}]}","result_parsing":{"parser_arg":["0","ledger","ledger_index"],"parser_func":"PARSE_CANONICAL"},"api_name":"ledger"}],
  "verifications":[
   {"name":"chain-id","parse_directive":{"function_template":"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"server_info\",\"params\":[{\"counters\":false}]}","function_tag":"VERIFICATION","result_parsing":{"parser_arg":["0","info","network_id"],"parser_func":"PARSE_CANONICAL"},"api_name":"server_info"},"values":[{"expected_value":"0"}]},
   {"name":"pruning","parse_directive":{"function_tag":"GET_BLOCK_BY_NUM"},"values":[{"latest_distance":500}]}]}]}
]}}`

// An XRP Ledger node answers a command it refuses the caller inside the result, under HTTP 200:
// noPermission (an admin-only command) or forbidden (the caller is barred). The registry reads both
// as access denied, but neither carries a refusal status (C6 is status-only, R-0.2), and the refusal
// path does not count them: an error reply that is not method-unknown, so the check decided nothing
// and the url is held (Q156). unknownCmd is the node saying it does not know the method, and still
// refuses the url.
func TestValidate_AnXRPLRefusalInsideTheResultHoldsTheURL(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ripple.json"), []byte(xrplCheckSpec), 0o600))
	spec, err := specutils.GetSpecFromLocalDirs([]string{dir}, "XRP")
	require.NoError(t, err)
	for _, tc := range []struct {
		errName string
		message string
		held    bool
	}{
		{"noPermission", "You don't have permission for this command.", true},
		{"forbidden", "Bad credentials.", true},
		{"unknownCmd", "Unknown method.", false},
	} {
		t.Run(tc.errName, func(t *testing.T) {
			chainParser, err := NewChainParser(spectypes.APIInterfaceJsonRPC)
			require.NoError(t, err)
			chainParser.SetSpec(spec)
			body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"error": tc.errName, "error_message": tc.message, "status": "error"}})
			require.NoError(t, err)
			cf := &ChainFetcher{
				endpoint:    &routersession.RPCProviderEndpoint{ChainID: "XRP", ApiInterface: spectypes.APIInterfaceJsonRPC, NodeUrls: []common.NodeUrl{{Url: "http://127.0.0.1:1"}}},
				chainRouter: statusReplyRouter{status: http.StatusOK, body: string(body)},
				chainParser: chainParser,
			}
			admission, _ := cf.ValidateCollections(context.Background())
			require.Len(t, admission.pass, 1)
			for _, check := range admission.pass[0].checks {
				require.Nil(t, RefusalOf(check.err), "%s: no refusal status", check.verification.Name)
				if tc.held && check.verification.Name == "chain-id" {
					require.Equal(t, common.RouterErrorNodeAccessDenied, answerVerdict(check.err), "the registry reads access denied")
				}
			}
			require.Equal(t, tc.held, admission.URLHeld(0))
			require.Equal(t, !tc.held, admission.URLRefused(0), "%v", admission.URLRefusal(0))
		})
	}
}

// A REST 2xx whose body is not JSON is not the protocol's shape: the check learned nothing about the
// node, and the url is held (Q156). The REST proxy lets such a body through when it reads as a jq
// program ("ok"), and the check used to read it as a bad reply that refused the url, where an HTML
// page, which the proxy stops, held it. A JSON body that lacks what the check reads is still the
// node's answer.
func TestValidate_ARESTBodyThatIsNotJSONHoldsTheURL(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		body string
		held bool
	}{
		{"plain text", "ok", true},
		{"a JSON object without the field", "{}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainParser, err := NewChainParser(spectypes.APIInterfaceRest)
			require.NoError(t, err)
			chainParser.SetSpec(spec)
			cf := &ChainFetcher{
				endpoint:    &routersession.RPCProviderEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: "http://127.0.0.1:1"}}},
				chainRouter: statusReplyRouter{status: http.StatusOK, body: tc.body},
				chainParser: chainParser,
			}
			admission, _ := cf.ValidateCollections(context.Background())
			require.Equal(t, tc.held, admission.URLHeld(0))
			require.Equal(t, !tc.held, admission.URLRefused(0), "%v", admission.URLRefusal(0))
			require.Equal(t, tc.held, admission.DecidedNothing())
		})
	}
}

// The same through the REST proxy a node url gets, which reads the body before the check does. An
// HTML page, which the proxy stops, and a plain-text "ok", which it lets through, both hold the url;
// a JSON object that lacks the field is the node's answer and refuses it.
func TestValidate_ARESTBodyThatIsNotJSONHoldsTheURLThroughTheRESTProxy(t *testing.T) {
	fixture.UseMockLogLevel()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		contentType string
		body        string
		held        bool
	}{
		{"an HTML page", "text/html", "<html><body>gateway</body></html>", true},
		{"plain text", "text/plain", "ok", true},
		{"a JSON object without the field", "application/json", "{}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(node.Close)
			chainParser, err := NewChainParser(spectypes.APIInterfaceRest)
			require.NoError(t, err)
			chainParser.SetSpec(spec)
			endpoint := &routersession.RPCProviderEndpoint{ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: node.URL}}}
			chainRouter, err := GetChainRouter(ctx, 1, endpoint, chainParser)
			require.NoError(t, err)
			chainFetcher := NewChainFetcher(ctx, &ChainFetcherOptions{ChainRouter: chainRouter, ChainParser: chainParser, Endpoint: endpoint})
			admission, _ := chainFetcher.ValidateCollections(ctx)
			require.Equal(t, tc.held, admission.URLHeld(0))
			require.Equal(t, !tc.held, admission.URLRefused(0), "%v", admission.URLRefusal(0))
		})
	}
}
