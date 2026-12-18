package rpcsmartrouter

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/stretchr/testify/require"
)

// liveParserOn is liveParser for any interface.
func liveParserOn(t *testing.T, chainID, apiInterface string) chainlib.ChainParser {
	t.Helper()
	parser, err := chainlib.NewChainParser(apiInterface)
	require.NoError(t, err)
	_, err = staticspec.Load(t.Context(), parser, []string{"../../specs/"}, routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface}, "", "")
	require.NoError(t, err)
	return parser
}

// reverifyInputsOn is reverifyInputsFor on a COSMOSHUB listener of apiInterface.
func reverifyInputsOn(t *testing.T, apiInterface string, parser chainlib.ChainParser, admissions *admissionRegistry, providers ...*routersession.RPCStaticProviderEndpoint) *chainReverifyInputs {
	t.Helper()
	return &chainReverifyInputs{
		chainParser:                parser,
		rpcEndpoint:                &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: apiInterface},
		convertProvidersToSessions: fakeConvert,
		configuredStatic:           providers,
		recordAdmission:            admissions.record,
		recordReverifiedAdmission:  admissions.recordReverified,
		admissionFor:               admissions.admissionFor,
		rateLimitHoldoff:           holdoff.NewRegistry(),
	}
}

// gatewayNotFound is a gRPC gateway's answer to a path it does not route, which the REST status table
// reads as data not held (a data-scope C3).
const gatewayNotFound = `{"code":5,"message":"Not Found","details":[]}`

// cosmosRESTNode is a COSMOSHUB REST node that passes every check the spec runs on it (chain-id,
// tx-indexing, pruning, simulate) until notFound is set, and from then on answers every request 404
// with gatewayNotFound, as a node behind a path its gateway does not route does.
func cosmosRESTNode(t *testing.T) (url string, notFound *atomic.Bool) {
	t.Helper()
	notFound = &atomic.Bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		answer := func(status int, body string) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
		const blocks = "/cosmos/base/tendermint/v1beta1/blocks/"
		switch {
		case notFound.Load():
			answer(http.StatusNotFound, gatewayNotFound)
		case r.URL.Path == "/cosmos/base/tendermint/v1beta1/node_info":
			answer(http.StatusOK, `{"default_node_info":{"network":"cosmoshub-4","other":{"tx_index":"on"}}}`)
		case r.URL.Path == blocks+"latest":
			answer(http.StatusOK, `{"block_id":{"hash":"AAEC"},"block":{"header":{"chain_id":"cosmoshub-4","height":"20000000"}}}`)
		case strings.HasPrefix(r.URL.Path, blocks):
			height := strings.TrimPrefix(r.URL.Path, blocks)
			answer(http.StatusOK, `{"block_id":{"hash":"AAEC"},"block":{"header":{"chain_id":"cosmoshub-4","height":"`+height+`"}}}`)
		case r.URL.Path == "/cosmos/tx/v1beta1/simulate":
			answer(http.StatusBadRequest, `{"code":3,"message":"invalid transaction","details":[]}`)
		default:
			answer(http.StatusNotFound, gatewayNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL, notFound
}

// A Cosmos REST node behind a path its gateway does not route answers every request 404 with the
// gateway's NotFound body, which the REST status table reads as data not held. No check it answers so
// asked it for data: chain-id, tx-indexing and simulate were answered 404, and so was the head read
// pruning needed. Each decided nothing (Q156). At boot the url is held, not refused. A re-verification
// keeps the url as it was, held or in rotation, and the provider paired, its demote count unmoved. The
// url used to be refused at boot, and a provider serving from it was demoted on the second pass.
func TestReverification_ARestNodeThatAnswers404ToEveryPathKeepsItsState(t *testing.T) {
	parser := liveParserOn(t, "COSMOSHUB", "rest")
	for _, tc := range []struct {
		name   string
		atBoot bool
	}{{"404 from boot: held, and kept held", true}, {"404 after boot: in rotation, and kept there", false}} {
		t.Run(tc.name, func(t *testing.T) {
			url, notFound := cosmosRESTNode(t)
			provider := &routersession.RPCStaticProviderEndpoint{Name: "p", ChainID: "COSMOSHUB", ApiInterface: "rest", NodeUrls: []common.NodeUrl{{Url: url}}}
			notFound.Store(tc.atBoot)
			admission, err := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
			require.NoError(t, err, "admitted")
			require.False(t, admission.URLRefused(0), "%v", admission.URLRefusal(0))
			require.Equal(t, tc.atBoot, admission.URLHeldUndecided(0), "held only for the checks a 404 answered")
			admissions := newAdmissionRegistry()
			admissions.record(provider, admission)

			notFound.Store(true)
			inputs := reverifyInputsOn(t, "rest", parser, admissions, provider)
			got := runCycles(t, inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}, 2*reverifyDemoteThreshold)
			require.Contains(t, got, provider.Name, "the provider stays paired")
			require.Empty(t, inputs.demoteFailStreak, "its demote count does not move")
			kept := admissions.admissionFor(provider)
			require.False(t, kept.URLRefused(0), "%v", kept.URLRefusal(0))
			require.Equal(t, tc.atBoot, kept.URLHeld(0), "the url keeps its state")
		})
	}
}

// A gRPC url whose connection is refused could not be dialed: a transport failure, which decided
// nothing about the node (Q156, C5). However many passes it lasts, a re-verification keeps the url as
// it was and the provider paired, its demote count unmoved, as it does for an HTTP url whose checks
// all fail on a refused connection. Each pass used to charge the dial to the url as a strike, and the
// second in a row demoted the provider. Boot, which reads no strikes, still refuses such a url.
func TestReverification_AGRPCUrlThatCannotBeDialedKeepsItsState(t *testing.T) {
	shortenVerifyDeadlines(t, time.Second)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	dead := "grpc://" + listener.Addr().String()
	require.NoError(t, listener.Close())

	parser := liveParserOn(t, "COSMOSHUB", "grpc")
	provider := &routersession.RPCStaticProviderEndpoint{Name: "p", ChainID: "COSMOSHUB", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{{Url: dead}}}
	refused, err := validateProviderCollections(t.Context(), provider, parser, time.Second)
	require.Error(t, err, "boot refuses it")
	require.True(t, refused.URLRefused(0))
	require.Equal(t, chainlib.CheckConnect, chainlib.FailedCheck(refused.URLRefusal(0)), "%v", refused.URLRefusal(0))

	admissions := newAdmissionRegistry()
	inputs := reverifyInputsOn(t, "grpc", parser, admissions, provider)
	got := runCycles(t, inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}, reverifyDemoteThreshold)
	require.Contains(t, got, provider.Name, "the provider stays paired")
	require.Empty(t, inputs.demoteFailStreak, "its demote count does not move")
	kept := admissions.admissionFor(provider)
	require.False(t, kept.URLRefused(0), "the url keeps its place: %v", kept.URLRefusal(0))
	require.False(t, refused.URLRefusalRan(0), "a url that could not be dialed is no strike")
}
