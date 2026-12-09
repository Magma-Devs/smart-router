package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5250 end to end: one success-rate rule on every interface. Each case sends one client request
// through the real router (SendRelay, real parser, real sender, real session manager, real
// upstreams), hands its analytics to the metrics the way a listener does (AddMetricForHttp), and
// reads the counters: the request moves exactly one outcome by exactly 1, and nothing else.

// outcomeCounters is a metrics manager on its own registry, with the listener's logger over it.
type outcomeCounters struct {
	registry *prometheus.Registry
	manager  *metrics.SmartRouterMetricsManager
	logs     *metrics.RPCConsumerLogs
}

func newOutcomeCounters(t *testing.T) *outcomeCounters {
	t.Helper()
	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	require.NotNil(t, manager)
	logs, err := metrics.NewRPCConsumerLogs(manager, nil, nil)
	require.NoError(t, err)
	return &outcomeCounters{registry: registry, manager: manager, logs: logs}
}

// on makes server meter its relays on these counters: the node-error metric the relay processor
// writes, and the per-endpoint families.
func (c *outcomeCounters) on(server *RPCSmartRouterServer) *RPCSmartRouterServer {
	server.rpcSmartRouterLogs = c.logs
	server.smartRouterEndpointMetrics = c.manager
	return server
}

// sum is family's value summed over the series whose labels hold every label in want.
func (c *outcomeCounters) sum(t *testing.T, family string, want map[string]string) float64 {
	t.Helper()
	families, err := c.registry.Gather()
	require.NoError(t, err)
	total := 0.0
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
		for _, metric := range f.GetMetric() {
			if labelsHold(metric, want) {
				total += metric.GetCounter().GetValue()
			}
		}
	}
	return total
}

func labelsHold(metric *dto.Metric, want map[string]string) bool {
	labels := map[string]string{}
	for _, pair := range metric.GetLabel() {
		labels[pair.GetName()] = pair.GetValue()
	}
	for name, value := range want {
		if labels[name] != value {
			return false
		}
	}
	return true
}

// counted is what the customer counters read after one request: the outcome series that moved and
// the failure reason, "" when no failure was counted.
type counted struct {
	outcome  string
	notFound string
	reason   string
}

// requireCountedOnce asserts the counters moved by exactly one request, under want, and nothing else.
func (c *outcomeCounters) requireCountedOnce(t *testing.T, want counted) {
	t.Helper()
	require.Equal(t, 1.0, c.sum(t, "smartrouter_customer_requests_total", nil), "exactly one request counted")
	require.Equal(t, 1.0, c.sum(t, "smartrouter_customer_requests_total", map[string]string{"outcome": want.outcome, "not_found": want.notFound}),
		"counted as %s, not_found=%s", want.outcome, want.notFound)
	if want.reason == "" {
		require.Zero(t, c.sum(t, "smartrouter_customer_requests_failed_total", nil), "no failure counted")
		return
	}
	require.Equal(t, 1.0, c.sum(t, "smartrouter_customer_requests_failed_total", nil), "exactly one failure counted")
	require.Equal(t, 1.0, c.sum(t, "smartrouter_customer_requests_failed_total", map[string]string{"reason": want.reason}), "the failure's reason")
}

// sendCounted sends body through server as an HTTP listener does and counts it on c as the listener
// does. It returns the request's analytics.
func (c *outcomeCounters) sendCounted(t *testing.T, server *RPCSmartRouterServer, url, body, connectionType string, timeout time.Duration) (*metrics.RelayMetrics, *common.RelayResult, error) {
	t.Helper()
	chainID, apiInterface := server.GetChainIdAndApiInterface()
	analytics := metrics.NewRelayAnalytics("acme", chainID, apiInterface)
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), utils.GenerateUniqueIdentifier()), timeout)
	defer cancel()
	result, err := server.SendRelay(ctx, url, body, connectionType, "acme", "", analytics, nil)
	c.logs.AddMetricForHttp(analytics, err, nil)
	return analytics, result, err
}

const (
	outcomeEthCall  = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000001","data":"0x"},"latest"]}`
	outcomeBlock100 = `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",false]}`
	outcomeReverted = `{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted","data":"0x"}}`
	outcomePruned   = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"missing trie node 1f2e3d4c (path ) state 0x1 is not available"}}`
	// A code and a message no rule reads. On an EVM chain an unmatched -32000 is still the node
	// software's server error, a provider fault (NODE_SERVER_ERROR), until ticket 5248 item 2 makes it
	// unknown; outside EVM it is unknown already (NEAR's case below).
	outcomeNoRuleKnows  = `{"jsonrpc":"2.0","id":1,"error":{"code":-32050,"message":"the frobnicator is out of sprockets"}}`
	nearNoRuleKnows     = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":"FROBNICATOR_OUT_OF_SPROCKETS"},"code":-32000,"message":"Server error"},"id":"1"}`
	outcomeNullBlock    = `{"jsonrpc":"2.0","id":1,"result":null}`
	outcomeServiceBusy  = `<html><body>503 Service Temporarily Unavailable</body></html>`
	outcomeEthWaitShort = 5 * time.Second
)

// The ticket's tests 1 to 7 on JSON-RPC, and the router's own replies, each through the real router.
func TestCustomerOutcome_JSONRPC(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	for _, tc := range []struct {
		name  string
		nodes []relayEndNode
		body  string
		want  counted
	}{
		{
			// Test 4: a clean answer.
			name:  "a clean answer is a success",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "success", notFound: "false"},
		},
		{
			// Test 1: the client gets the node's revert, and only the caller-error count moves.
			name:  "a revert is the caller's error",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, outcomeReverted, 0)}, {"node-b", relayEndReply(http.StatusOK, outcomeReverted, 0)}},
			body:  outcomeEthCall,
			want:  counted{outcome: "caller_error", notFound: "false"},
		},
		{
			// Test 2, the router's own not-found answer: a null for a block named by its number, from
			// every provider asked, is served as an answer that the block is not there.
			name:  "a null block from every provider is a not-found success",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, outcomeNullBlock, 0)}, {"node-b", relayEndReply(http.StatusOK, outcomeNullBlock, 0)}},
			body:  outcomeBlock100,
			want:  counted{outcome: "success", notFound: "true"},
		},
		{
			// Test 3.
			name:  "a 503 from every provider is a failure",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}, {"node-b", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonProviderFault},
		},
		{
			// Test 6.
			name:  "pruned from every provider is a cannot-serve failure",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, outcomePruned, 0)}, {"node-b", relayEndReply(http.StatusOK, outcomePruned, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonCannotServe},
		},
		{
			// Test 7.
			name:  "an error no rule recognises is an unknown failure",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, outcomeNoRuleKnows, 0)}, {"node-b", relayEndReply(http.StatusOK, outcomeNoRuleKnows, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonUnknown},
		},
		{
			name:  "no provider answering is the router's no-answer failure",
			nodes: []relayEndNode{{"node-a", nil}, {"node-b", nil}},
			body:  relayEndRead,
			want:  counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonNoProviderAnswer},
		},
		{
			name: "no provider configured is the router's no-providers failure",
			body: relayEndRead,
			want: counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonNoProviders},
		},
		{
			// REQUEST_REFUSED, counted under method="unparsed" since no method could be read.
			name:  "a body that is not JSON is the caller's error",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}},
			body:  `{"jsonrpc":"2.0","id":1,"method":`,
			want:  counted{outcome: "caller_error", notFound: "false"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, tc.nodes...))
			_, _, _ = counters.sendCounted(t, server, "", tc.body, http.MethodPost, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}
}

// A request refused before its method could be read is counted under method="unparsed".
func TestCustomerOutcome_AnUnparsedRefusalIsCountedAsUnparsed(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
	analytics, _, err := counters.sendCounted(t, server, "", `not json`, http.MethodPost, outcomeEthWaitShort)
	require.Error(t, err)
	require.Equal(t, metrics.RequestOutcomeCallerError, analytics.Outcome)
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_customer_requests_total", map[string]string{"method": metrics.UnparsedRequestMethod, "outcome": "caller_error"}))
}

// Test 5: a caller's error moves nothing that counts against a provider: no failure sample for its
// score, no strike that could take it out of rotation, no node-error count. A provider fault does
// both, so the harness is shown to see them.
func TestCustomerOutcome_ACallersErrorCountsAgainstNoProvider(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	for _, tc := range []struct {
		name        string
		reply       string
		callerError bool
	}{
		{"a revert", outcomeReverted, true},
		{"the control: a node error no rule makes the caller's", outcomeNoRuleKnows, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			spy := &scoringSpyOptimizer{ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")}
			server, _ := newRelayEndServerScoredBy(t, spy, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				[]relayEndNode{{"node-a", relayEndReply(http.StatusOK, tc.reply, 0)}}, nil)
			counters.on(server)
			_, _, err := counters.sendCounted(t, server, "", outcomeEthCall, http.MethodPost, outcomeEthWaitShort)
			require.NoError(t, err, "the client gets the node's reply")

			nodeErrors := counters.sum(t, "smartrouter_node_errors_total", nil)
			if tc.callerError {
				require.Equal(t, 1.0, counters.sum(t, "smartrouter_customer_requests_total", map[string]string{"outcome": "caller_error"}))
				require.Zero(t, nodeErrors, "a caller's error is no provider's node error")
				require.Zero(t, spy.failures.Load(), "a caller's error is no failure sample for the provider's score")
				return
			}
			require.Equal(t, 1.0, nodeErrors, "the control's node error is counted")
		})
	}
}

// Test 2 with a chain's not-found row: NEAR's UNKNOWN_BLOCK (a C3 verdict whose reason is
// not_found) from every provider asked is a success beside not_found="true". A C2 and a C5 of the
// same chain are counted as the caller's error and a provider fault, and test 7's unmatched -32000
// as unknown.
func TestCustomerOutcome_NotFoundRow(t *testing.T) {
	rand.InitRandomSeed()
	registerNEARFamilies(t)
	for _, tc := range []struct {
		name    string
		reply   string
		request string
		want    counted
	}{
		{"UNKNOWN_BLOCK", nearUnknownBlock, nearBlockAt, counted{outcome: "success", notFound: "true"}},
		{"INVALID_SHARD_ID", nearInvalidShard, nearChunkOfShard, counted{outcome: "caller_error", notFound: "false"}},
		{"NOT_SYNCED_YET", nearNotSyncedYet, nearEarliestAvailable, counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonProviderFault}},
		// Test 7 as the ticket words it: a -32000 whose message no row matches.
		{"a -32000 no row matches", nearNoRuleKnows, nearBlockAt, counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonUnknown}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "NEAR")
			server, _, _ := nearRouterOf(t, "NEAR", optimizer, upstreamReply{http.StatusOK, tc.reply}, upstreamReply{http.StatusOK, tc.reply})
			counters.on(server)
			_, _, _ = counters.sendCounted(t, server, "", tc.request, http.MethodPost, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}
}

// A write whose outcome is unknown is a failure, counted outcome_unknown.
func TestCustomerOutcome_AnUnknownWriteIsAFailure(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndSilent}, relayEndNode{"node-b", relayEndSilent}))
	_, _, err := counters.sendCounted(t, server, "", relayEndWrite, http.MethodPost, 1500*time.Millisecond)
	require.ErrorIs(t, err, errUnknownWriteOutcome)
	counters.requireCountedOnce(t, counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonOutcomeUnknown})
}

// The same rule on the other interfaces, each through the real router with its bundled or test spec.
func TestCustomerOutcome_EveryInterface(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name                  string
		chainID, apiInterface string
		parser                func(t *testing.T) chainlib.ChainParser
		nodes                 []relayEndNode
		url, body, connection string
		want                  counted
	}{
		{
			name: "Tendermint RPC: an answer is a success", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC,
			parser: func(t *testing.T) chainlib.ChainParser {
				return relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
			},
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{"node_info":{"network":"cosmoshub-4"},"sync_info":{"latest_block_height":"100"}}}`, 0)}},
			body:  `{"jsonrpc":"2.0","method":"status","params":{},"id":1}`,
			want:  counted{outcome: "success", notFound: "false"},
		},
		{
			name: "Tendermint RPC: a 503 from every provider is a failure", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC,
			parser: func(t *testing.T) chainlib.ChainParser {
				return relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
			},
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}, {"node-b", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}},
			body:  `{"jsonrpc":"2.0","method":"status","params":{},"id":1}`,
			want:  counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonProviderFault},
		},
		{
			name: "REST: an address the chain cannot decode is the caller's error", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceRest,
			parser: func(t *testing.T) chainlib.ChainParser {
				return relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest)
			},
			nodes: []relayEndNode{
				{"node-a", relayEndReply(http.StatusBadRequest, `{"code":3,"message":"decoding bech32 failed: invalid checksum","details":[]}`, 0)},
				{"node-b", relayEndReply(http.StatusBadRequest, `{"code":3,"message":"decoding bech32 failed: invalid checksum","details":[]}`, 0)},
			},
			url: "/cosmos/bank/v1beta1/balances/cosmos1demoacme", connection: http.MethodGet,
			want: counted{outcome: "caller_error", notFound: "false"},
		},
		{
			name: "GraphQL: a write a node took is a success", chainID: "SUI", apiInterface: spectypes.APIInterfaceGraphQL, parser: relayEndSuiGraphQLParser,
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, `{"data":{"executeTransaction":{"effects":{"status":"SUCCESS","digest":"`+relayEndSuiDigest+`"}}}}`, 0)}},
			body:  relayEndSuiGraphQLSubmit, connection: http.MethodPost,
			want: counted{outcome: "success", notFound: "false"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, tc.chainID, tc.apiInterface, tc.parser(t), tc.nodes...))
			_, _, _ = counters.sendCounted(t, server, tc.url, tc.body, tc.connection, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}
}

// gRPC: a node's status is read by the registry's gRPC rows and counted by the same classes as on
// every other interface.
func TestCustomerOutcome_GRPCStatusesByClass(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    codes.Code
		message string
		want    customerOutcome
	}{
		{"InvalidArgument is the caller's", codes.InvalidArgument, "invalid address: decoding bech32 failed", outcomeCallerError},
		{"Unavailable is a provider fault", codes.Unavailable, "connection closed", outcomeFailure(metrics.FailureReasonProviderFault)},
		{"ResourceExhausted is a throttle", codes.ResourceExhausted, "rate limit exceeded", outcomeFailure(metrics.FailureReasonThrottled)},
		// NODE_DATA_NOT_HELD names no reason, so it is no not-found row: "cannot serve here".
		{"NotFound is cannot serve here", codes.NotFound, "block 17 not found", outcomeFailure(metrics.FailureReasonCannotServe)},
		// UNAUTHENTICATED and PERMISSION_DENIED have no gRPC row yet (ticket 5132's status rules): they
		// read as unknown, and are counted so, until a row gives them a class.
		{"Unauthenticated has no row yet", codes.Unauthenticated, "invalid api key", outcomeFailure(metrics.FailureReasonUnknown)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict := common.ClassifyError(nil, common.ChainFamilyUnknown, common.TransportGRPC, int(tc.code), tc.message)
			result := &common.RelayResult{IsNodeError: true, StatusCode: int(tc.code), Reply: &pairingtypes.RelayReply{}}
			result.ApplyRouterErrorClassification(verdict)
			end := &relayEnd{outcome: relayOutcomeNodeError}
			returned := &relayEndAttempt{routerError: verdict, statusCode: int(tc.code)}
			require.Equal(t, tc.want, customerOutcomeOf(relayEndInput{result: result}, end, returned), "verdict %s", verdict.Name)
		})
	}
}

// The router's own replies, each counted as the failure it is, and a refusal of the request as the
// caller's error.
func TestCustomerOutcome_TheRoutersOwnReplies(t *testing.T) {
	pinNotConfigured := fmt.Errorf("%w: %w", routersession.SelectedProviderUnavailableError, routersession.SelectedProviderNotConfiguredError)
	for _, tc := range []struct {
		name    string
		outcome string // the relay_end outcome
		err     error
		result  *common.RelayResult
		want    customerOutcome
	}{
		{"a pin on a provider that cannot be asked", relayOutcomeRejectedBeforeDispatch, routersession.SelectedProviderUnavailableError, nil, outcomeFailure(metrics.FailureReasonProviderUnavailable)},
		{"a pin on a name the router does not have", relayOutcomeRejectedBeforeDispatch, pinNotConfigured, nil, outcomeCallerError},
		{"no provider in the pool", relayOutcomeRejectedBeforeDispatch, routersession.PairingListEmptyError, nil, outcomeFailure(metrics.FailureReasonNoProviders)},
		{"every endpoint disabled", relayOutcomeRejectedBeforeDispatch, routersession.AllProviderEndpointsDisabledError, nil, outcomeFailure(metrics.FailureReasonNoProviders)},
		{
			"cross-validation that cannot be staffed", relayOutcomeNoAnswer, errors.New("cross-validation failed"),
			&common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonInsufficientCapacity}, outcomeFailure(metrics.FailureReasonNoProviders),
		},
		{
			"cross-validation whose providers disagree", relayOutcomeNoAnswer, errors.New("cross-validation failed"),
			&common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement}, outcomeFailure(metrics.FailureReasonNoProviderAnswer),
		},
		{"headers the caller sent that the router cannot use", relayOutcomeRejectedBeforeDispatch, common.NewCallerRefusal("invalid cross-validation max-participants: must be a positive integer"), nil, outcomeCallerError},
		{"a batch over the limit", relayOutcomeRejectedBeforeDispatch, chainlib.ErrBatchRequestSizeExceeded, nil, outcomeCallerError},
		{"the budget ran out before a provider was asked", relayOutcomeRejectedBeforeDispatch, context.DeadlineExceeded, nil, outcomeFailure(metrics.FailureReasonNoProviderAnswer)},
		{"no provider answered", relayOutcomeNoAnswer, errors.New("failed relay, insufficient results"), nil, outcomeFailure(metrics.FailureReasonNoProviderAnswer)},
		{"the router's own machinery", relayOutcomeRouterError, routerFault{errors.New("lost the result")}, nil, outcomeFailure(metrics.FailureReasonRouterFault)},
		{"a write that may have run", relayOutcomeWriteUnknown, &unclearWriteError{reason: "a node did not answer"}, nil, outcomeFailure(metrics.FailureReasonOutcomeUnknown)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := &relayEnd{outcome: tc.outcome}
			require.Equal(t, tc.want, customerOutcomeOf(relayEndInput{err: tc.err, cause: tc.err, result: tc.result}, end, nil))
		})
	}
}

// An upstream's error status, when no node answer was forwarded, is counted by the best of them
// (Part I R-K), the answer the client is shown.
func TestCustomerOutcome_AnUpstreamsErrorStatusByItsClass(t *testing.T) {
	attempt := func(status int) relayEndAttempt {
		return relayEndAttempt{transport: true, statusCode: status}
	}
	for _, tc := range []struct {
		name     string
		attempts relayEndAttempts
		want     customerOutcome
	}{
		{"a 429 beats a 403", relayEndAttempts{attempt(http.StatusForbidden), attempt(http.StatusTooManyRequests)}, outcomeFailure(metrics.FailureReasonThrottled)},
		{"a 403 alone refuses the router", relayEndAttempts{attempt(http.StatusForbidden)}, outcomeFailure(metrics.FailureReasonRefusesUs)},
		{"an attempt with no status is no answer", relayEndAttempts{{transport: true}}, outcomeFailure(metrics.FailureReasonNoProviderAnswer)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := &relayEnd{outcome: relayOutcomeNoAnswer, attempts: tc.attempts}
			require.Equal(t, tc.want, customerOutcomeOf(relayEndInput{err: errors.New("failed relay")}, end, nil))
		})
	}
}

// A well-formed JSON-RPC error inside a 5xx is decided by its row, whatever the status (Part I,
// "Which decides the class: the status or the body"): a caller's mistake there is the caller's
// error, not a provider fault, as endpoint health reads it (healthVerdict) and as Part I R-0.3
// requires on the success rate. A well-formed error no row matches falls back to the status.
func TestCustomerOutcome_ACallersMistakeInsideA5xxIsTheCallersError(t *testing.T) {
	rand.InitRandomSeed()
	const (
		invalidParams = `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string has length 2, want 40 for common.Address"}}`
		revertedCode3 = `{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted","data":"0x"}}`
	)
	eth := ethJsonRPCParser(t)
	for _, tc := range []struct {
		name  string
		reply string
		body  string
		want  counted
	}{
		{"-32602 under a 500", invalidParams, outcomeEthCall, counted{outcome: "caller_error", notFound: "false"}},
		{"a revert under a 500", revertedCode3, outcomeEthCall, counted{outcome: "caller_error", notFound: "false"}},
		// The control: a well-formed error no row matches is decided by its 500, a provider fault.
		{"an error no row matches under a 500", outcomeNoRuleKnows, relayEndRead, counted{outcome: "failure", notFound: "false", reason: metrics.FailureReasonProviderFault}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				relayEndNode{"node-a", relayEndReply(http.StatusInternalServerError, tc.reply, 0)},
				relayEndNode{"node-b", relayEndReply(http.StatusInternalServerError, tc.reply, 0)}))
			_, _, _ = counters.sendCounted(t, server, "", tc.body, http.MethodPost, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}
}

// The router's no-providers and no-answer replies by Avi's ruling 919-7, read the way the
// router's own replies read them (chainlib.NotServedRouterReplyCode): NO_PROVIDERS only when the
// request was sent to no provider; once a provider was asked, the same error is no answer.
func TestCustomerOutcome_NoProvidersOnlyWhenNothingWasSent(t *testing.T) {
	sent := relayEndAttempts{{upstream: "node-a", outcome: attemptOutcomeTransportError, transport: true, sent: true}}
	notSent := relayEndAttempts{{upstream: "node-a", outcome: attemptOutcomeNotSent}}
	for _, tc := range []struct {
		name     string
		err      error
		attempts relayEndAttempts
		want     customerOutcome
	}{
		{"the pool emptied before any provider was asked", routersession.PairingListEmptyError, nil, outcomeFailure(metrics.FailureReasonNoProviders)},
		{"the pool emptied after a provider was asked", routersession.PairingListEmptyError, sent, outcomeFailure(metrics.FailureReasonNoProviderAnswer)},
		{"every endpoint disabled after a provider was asked", routersession.AllProviderEndpointsDisabledError, sent, outcomeFailure(metrics.FailureReasonNoProviderAnswer)},
		{"every provider too far behind, after a provider was asked", routersession.ConsistencyPreValidationError, sent, outcomeFailure(metrics.FailureReasonNoProviderAnswer)},
		{"the pool emptied after an attempt that was never sent", routersession.PairingListEmptyError, notSent, outcomeFailure(metrics.FailureReasonNoProviders)},
		// A JSON gRPC request the router could build for no provider says itself that no node got it.
		{"a gRPC request built for no provider", common.GRPCRequestNotSentError, notSent, outcomeFailure(metrics.FailureReasonNoProviders)},
		{"a pinned provider that already failed this request", routersession.SelectedProviderAlreadyFailedError, sent, outcomeFailure(metrics.FailureReasonProviderUnavailable)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := &relayEnd{outcome: relayOutcomeNoAnswer, attempts: tc.attempts}
			require.Equal(t, tc.want, customerOutcomeOf(relayEndInput{err: tc.err, cause: tc.err}, end, nil))
			// The counter and the reply name the failure alike.
			code := chainlib.NotServedRouterReplyCode(tc.err, len(tc.attempts) == tc.attempts.notSent())
			require.Equal(t, map[string]string{
				chainlib.RouterReplyNoProviders.Name:         metrics.FailureReasonNoProviders,
				chainlib.RouterReplyNoProviderAnswer.Name:    metrics.FailureReasonNoProviderAnswer,
				chainlib.RouterReplyProviderUnavailable.Name: metrics.FailureReasonProviderUnavailable,
			}[code.Name], tc.want.reason)
		})
	}
}
