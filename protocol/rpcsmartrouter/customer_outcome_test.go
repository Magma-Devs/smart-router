package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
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
// reads smartrouter_requests_outcome_total: the request moves exactly one of its series, by exactly 1.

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

// counted is what smartrouter_requests_outcome_total reads after one request: the outcome and
// not_found of the series that moved.
type counted struct {
	outcome  string
	notFound string
}

// requireCountedOnce asserts the request moved exactly one series of smartrouter_requests_outcome_total,
// the one under want, by exactly 1: the family's total and want's series both moved by 1. It reads
// no other family.
func (c *outcomeCounters) requireCountedOnce(t *testing.T, want counted) {
	t.Helper()
	require.Equal(t, 1.0, c.sum(t, "smartrouter_requests_outcome_total", nil), "exactly one request counted")
	require.Equal(t, 1.0, c.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": want.outcome, "not_found": want.notFound}),
		"counted as %s, not_found=%s", want.outcome, want.notFound)
}

// sendCounted sends body through server as an HTTP listener does and counts it on c as the listener
// does. It returns the request's analytics.
func (c *outcomeCounters) sendCounted(t *testing.T, server *RPCSmartRouterServer, url, body, connectionType string, timeout time.Duration, metadata ...pairingtypes.Metadata) (*metrics.RelayMetrics, *common.RelayResult, error) {
	t.Helper()
	chainID, apiInterface := server.GetChainIdAndApiInterface()
	analytics := metrics.NewRelayAnalytics("acme", chainID, apiInterface)
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), utils.GenerateUniqueIdentifier()), timeout)
	defer cancel()
	result, err := server.SendRelay(ctx, url, body, connectionType, "acme", "", analytics, metadata)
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
	outcomeNoRuleKnows = `{"jsonrpc":"2.0","id":1,"error":{"code":-32050,"message":"the frobnicator is out of sprockets"}}`
	nearNoRuleKnows    = `{"jsonrpc":"2.0","error":{"name":"HANDLER_ERROR","cause":{"name":"FROBNICATOR_OUT_OF_SPROCKETS"},"code":-32000,"message":"Server error"},"id":"1"}`
	outcomeNullBlock   = `{"jsonrpc":"2.0","id":1,"result":null}`
	// outcomeNodeInternal is a provider fault (C5) under a 200 before and after ticket 5248, the
	// control a caller's error is told apart from.
	outcomeNodeInternal = `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`
	// outcomeGraphQLNoRuleKnows is a GraphQL error whose code no row names.
	outcomeGraphQLNoRuleKnows = `{"errors":[{"message":"the frobnicator is out of sprockets","extensions":{"code":"FROBNICATOR_EMPTY"}}]}`
	outcomeServiceBusy        = `<html><body>503 Service Temporarily Unavailable</body></html>`
	outcomeEthWaitShort       = 5 * time.Second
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
			want:  counted{outcome: "answer", notFound: "false"},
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
			want:  counted{outcome: "answer", notFound: "true"},
		},
		{
			// Test 3.
			name:  "a 503 from every provider is a failure",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}, {"node-b", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "provider_fault", notFound: "false"},
		},
		{
			// Test 6.
			name:  "pruned from every provider is a cannot-serve failure",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, outcomePruned, 0)}, {"node-b", relayEndReply(http.StatusOK, outcomePruned, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "cannot_serve", notFound: "false"},
		},
		{
			// Test 7.
			name:  "an error no rule recognises is an unknown failure",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, outcomeNoRuleKnows, 0)}, {"node-b", relayEndReply(http.StatusOK, outcomeNoRuleKnows, 0)}},
			body:  relayEndRead,
			want:  counted{outcome: "unknown", notFound: "false"},
		},
		{
			name:  "no provider answering is the router's no-answer failure",
			nodes: []relayEndNode{{"node-a", nil}, {"node-b", nil}},
			body:  relayEndRead,
			want:  counted{outcome: "router:NO_PROVIDER_ANSWER", notFound: "false"},
		},
		{
			name: "no provider configured is the router's no-providers failure",
			body: relayEndRead,
			want: counted{outcome: "router:NO_PROVIDERS", notFound: "false"},
		},
		{
			// REQUEST_REFUSED on its own line beside caller_error (Part I R-D), counted under
			// method="unparsed" since no method could be read.
			name:  "a body that is not JSON is the router's refusal",
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}},
			body:  `{"jsonrpc":"2.0","id":1,"method":`,
			want:  counted{outcome: "router:REQUEST_REFUSED", notFound: "false"},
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

// A request refused before its method could be read is counted router:REQUEST_REFUSED (Part I R-C:
// an unparseable request is refused) under method="unparsed".
func TestCustomerOutcome_AnUnparsedRefusalIsCountedAsUnparsed(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
	analytics, _, err := counters.sendCounted(t, server, "", `not json`, http.MethodPost, outcomeEthWaitShort)
	require.Error(t, err)
	require.Equal(t, metrics.RequestOutcomeRequestRefused, analytics.Outcome)
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"method": metrics.UnparsedRequestMethod, "outcome": "router:REQUEST_REFUSED"}))
	require.Zero(t, counters.sum(t, "smartrouter_customer_requests_total", nil), "the customer families count no request without a method, as on main")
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
		{"the control: a provider fault", outcomeNodeInternal, false},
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
				require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": "caller_error"}))
				require.Zero(t, nodeErrors, "a caller's error is no provider's node error")
				require.Zero(t, spy.failures.Load(), "a caller's error is no failure sample for the provider's score")
				return
			}
			require.Equal(t, 1.0, nodeErrors, "the control's node error is counted")
			// The harness sees a failure sample when there is one: the caller's case above reads zero
			// because none was sent, not because none could be seen.
			require.Eventually(t, func() bool { return spy.failures.Load() >= 1 }, 5*time.Second, 10*time.Millisecond,
				"the control's provider fault is a failure sample for the provider's score")
		})
	}
}

// Test 2 with a chain's not-found row (a C3 verdict whose reason is not_found) from every provider
// asked: a success beside not_found="true". The row is Solana's -32009, a slot skipped or missing in
// long-term storage (CHAIN_SOLANA_MISSING_LONG_TERM), the not-found row ticket 5279 is about and the
// only one left once it lands; NEAR's UNKNOWN_BLOCK, Starknet's 24 and 29 and bitcoind's other -5 then
// keep failing over as pruned and behind rows. Until ticket 5279's registry is on this tree -32009
// declares no reason, and bitcoind's other -5 is the not-found row instead. Each case runs while its
// verdict is one, and at least one must. NEAR's C2 and C5 are counted as the caller's error and a
// provider fault, and test 7's unmatched -32000 as unknown.
func TestCustomerOutcome_NotFoundRow(t *testing.T) {
	rand.InitRandomSeed()
	ran := 0
	for _, row := range []struct {
		name, chainID, request, reply string
		verdict                       *common.RouterError
	}{
		{"Solana's -32009", "SOLANA", solanaGetBlockOfSlotOne, solanaSlotMissing, common.RouterErrorChainSolanaMissingLongTerm},
		{"bitcoind's other -5, until ticket 5279", "BTC", bitcoindGetTxOutProofV2, bitcoindTxNotYetInBlockV2, common.RouterErrorChainBitcoinInvalidAddressOrKey},
	} {
		t.Run(row.name, func(t *testing.T) {
			if row.verdict.Reason != spectypes.ErrorReasonNotFound {
				t.Skipf("%s is no not-found row in this tree's registry (reason %q)", row.verdict.Name, row.verdict.Reason)
			}
			ran++
			counters := newOutcomeCounters(t)
			server, hits, _ := threeProviderRouter(t, row.chainID, provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, row.chainID),
				func(int64) upstreamReply { return upstreamReply{http.StatusOK, row.reply} })
			counters.on(server)
			_, _, _ = counters.sendCounted(t, server, "", row.request, http.MethodPost, outcomeEthWaitShort)
			require.Positive(t, hits.Load(), "a provider was asked")
			counters.requireCountedOnce(t, counted{outcome: "answer", notFound: "true"})
		})
	}
	require.Positive(t, ran, "a chain's not-found row was counted")
	registerNEARFamilies(t)
	for _, tc := range []struct {
		name    string
		reply   string
		request string
		want    counted
	}{
		{"INVALID_SHARD_ID", nearInvalidShard, nearChunkOfShard, counted{outcome: "caller_error", notFound: "false"}},
		{"NOT_SYNCED_YET", nearNotSyncedYet, nearEarliestAvailable, counted{outcome: "provider_fault", notFound: "false"}},
		// Test 7 as the ticket words it: a -32000 whose message no row matches.
		{"a -32000 no row matches", nearNoRuleKnows, nearBlockAt, counted{outcome: "unknown", notFound: "false"}},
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

// bitcoindGetTxOutProofV2 asks for a transaction's proof of inclusion, and bitcoindTxNotYetInBlockV2
// is the answer of a node that holds no block with the transaction: one that keeps no transaction
// index once the transaction's outputs are spent, or one behind the block that holds it. It is a -5
// no narrower bitcoind row reads (CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY), in the 200 a JSON-RPC 2.0
// request gets from bitcoind 28 and later.
const (
	bitcoindGetTxOutProofV2   = `{"jsonrpc":"2.0","id":"rf","method":"gettxoutproof","params":[["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]]}`
	bitcoindTxNotYetInBlockV2 = `{"jsonrpc":"2.0","error":{"code":-5,"message":"Transaction not yet in block"},"id":"rf"}`
)

// solanaGetBlockOfSlotOne asks for slot 1, and solanaSlotMissing is the answer of a node that does
// not hold it: skipped, or missing in long-term storage (-32009).
const (
	solanaGetBlockOfSlotOne = `{"jsonrpc":"2.0","id":1,"method":"getBlock","params":[1,{"encoding":"json","maxSupportedTransactionVersion":0}]}`
	solanaSlotMissing       = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 1 was skipped, or missing in long-term storage"},"id":1}`
)

// A write whose outcome is unknown is a failure, counted outcome_unknown.
func TestCustomerOutcome_AnUnknownWriteIsAFailure(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndSilent}, relayEndNode{"node-b", relayEndSilent}))
	_, _, err := counters.sendCounted(t, server, "", relayEndWrite, http.MethodPost, 1500*time.Millisecond)
	require.ErrorIs(t, err, errUnknownWriteOutcome)
	counters.requireCountedOnce(t, counted{outcome: "router:OUTCOME_UNKNOWN", notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"write": "true", "write_outcome": "unknown", "client_gone": "false"}),
		"a write, and the outcome its reply names (Part I R-D)")
}

// R-D's labels beside the outcome: a read is write="false" with write_outcome="none"; a write takes
// the outcome its reply's Router-Write-Outcome names; a client that hung up first is client_gone,
// and with no reply chosen the request is router:NO_PROVIDER_ANSWER, a write's outcome unknown.
func TestCustomerOutcome_WhatIsCountedBesideTheOutcome(t *testing.T) {
	gone, hangUp := context.WithCancel(context.Background())
	hangUp()
	rejected := &common.RelayResult{Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: "rejected"}}}}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		in   relayEndInput
		end  *relayEnd
		from customerOutcome
		want customerOutcome
	}{
		{"a read", context.Background(), relayEndInput{}, &relayEnd{hasReply: true}, outcomeAnswer, outcomeAnswer},
		{
			"a write its reply names", context.Background(),
			relayEndInput{result: rejected},
			&relayEnd{stateful: true, hasReply: true}, outcomeCallerError,
			customerOutcome{outcome: metrics.RequestOutcomeCallerError, write: true, writeOutcome: "rejected"},
		},
		{
			"a write that may have run, its reply naming none", context.Background(),
			relayEndInput{},
			&relayEnd{stateful: true}, outcomeOf(metrics.RequestOutcomeOutcomeUnknown),
			customerOutcome{outcome: metrics.RequestOutcomeOutcomeUnknown, write: true, writeOutcome: "unknown"},
		},
		{
			"a client gone after its reply was chosen", gone,
			relayEndInput{},
			&relayEnd{hasReply: true}, outcomeAnswer,
			customerOutcome{outcome: metrics.RequestOutcomeAnswer, clientGone: true},
		},
		{
			"a client gone before any reply", gone,
			relayEndInput{err: context.Canceled, cause: context.Canceled},
			&relayEnd{stateful: true}, outcomeOf(metrics.RequestOutcomeRouterFault),
			customerOutcome{outcome: metrics.RequestOutcomeNoProviderAnswer, write: true, writeOutcome: "unknown", clientGone: true},
		},
		{"not counted stays not counted", gone, relayEndInput{}, &relayEnd{}, customerOutcome{}, customerOutcome{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.from.ofRequest(tc.ctx, tc.in, tc.end))
		})
	}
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
			want:  counted{outcome: "answer", notFound: "false"},
		},
		{
			name: "Tendermint RPC: a 503 from every provider is a failure", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC,
			parser: func(t *testing.T) chainlib.ChainParser {
				return relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
			},
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}, {"node-b", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}},
			body:  `{"jsonrpc":"2.0","method":"status","params":{},"id":1}`,
			want:  counted{outcome: "provider_fault", notFound: "false"},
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
			want: counted{outcome: "answer", notFound: "false"},
		},
		{
			// R-G: a 2xx reply carrying an error no row recognises is unknown, not C3, though its
			// verdict (NODE_UNRECOGNIZED_ERROR) rides on the node-capability subcategory to be
			// retried without blame.
			name: "GraphQL: an error no row recognises inside a 200 is unknown", chainID: "SUI", apiInterface: spectypes.APIInterfaceGraphQL, parser: relayEndSuiGraphQLParser,
			nodes: []relayEndNode{
				{"node-a", relayEndReply(http.StatusOK, outcomeGraphQLNoRuleKnows, 0)},
				{"node-b", relayEndReply(http.StatusOK, outcomeGraphQLNoRuleKnows, 0)},
			},
			body: `{"query":"query { chainIdentifier }"}`, connection: http.MethodPost,
			want: counted{outcome: "unknown", notFound: "false"},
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

// One provider answers an error no row recognises inside a 200 (R-G's unknown), another a C3 inside
// a 200 (FEATURE_UNAVAILABLE, the feature is off on that node). R-K ranks unknown with C5, below C3:
// the client gets the C3 and the request counts cannot_serve, whichever provider was asked first. The
// pick and the count are one decision (relaycore.failureKindOf); they used to disagree, and the
// count followed arrival order.
func TestCustomerOutcome_ACannotServeReplyOutranksAnErrorNoRowRecognises(t *testing.T) {
	rand.InitRandomSeed()
	const featureOff = `{"errors":[{"message":"the feature is switched off on this node","extensions":{"code":"FEATURE_UNAVAILABLE"}}]}`
	firstAsked := map[string]int{}
	for run := 0; run < 24; run++ {
		var mu sync.Mutex
		var asked []string
		node := func(body string) http.HandlerFunc {
			reply := relayEndReply(http.StatusOK, body, 0)
			return func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				asked = append(asked, body)
				mu.Unlock()
				reply(w, r)
			}
		}
		// Each run swaps which upstream holds which reply, so neither a fixed nor a random first
		// pick decides the result.
		bodies := []string{outcomeGraphQLNoRuleKnows, featureOff}
		if run%2 == 1 {
			bodies[0], bodies[1] = bodies[1], bodies[0]
		}
		counters := newOutcomeCounters(t)
		server := counters.on(newRelayEndServer(t, "SUI", spectypes.APIInterfaceGraphQL, outcomeSuiGraphQLReadParser(t),
			relayEndNode{"node-a", node(bodies[0])}, relayEndNode{"node-b", node(bodies[1])}))
		_, result, _ := counters.sendCounted(t, server, "", `{"query":"query { chainIdentifier }"}`, http.MethodPost, outcomeEthWaitShort)
		counters.requireCountedOnce(t, counted{outcome: "cannot_serve", notFound: "false"})
		require.NotNil(t, result, "run %d", run)
		require.Equal(t, featureOff, string(result.GetReply().GetData()), "run %d: the C3 is the reply", run)
		mu.Lock()
		require.Len(t, asked, 2, "run %d: both providers asked", run)
		firstAsked[asked[0]]++
		mu.Unlock()
	}
	require.NotZero(t, firstAsked[outcomeGraphQLNoRuleKnows], "some run asked the unknown reply's provider first")
	require.NotZero(t, firstAsked[featureOff], "some run asked the C3's provider first")
}

// outcomeSuiGraphQLReadParser lists Sui GraphQL's chainIdentifier, a read: a reply that fails on one
// provider is asked of the next (an unlisted method ends at its first provider).
func outcomeSuiGraphQLReadParser(t *testing.T) chainlib.ChainParser {
	t.Helper()
	parser, err := chainlib.NewGraphQLChainParser()
	require.NoError(t, err)
	parser.SetSpec(spectypes.Spec{
		Index: "SUI", Enabled: true, AverageBlockTime: 400,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGraphQL, Type: http.MethodPost},
			Apis: []*spectypes.Api{{
				Name: "chainIdentifier", Enabled: true, ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			}},
		}},
	})
	return parser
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
		{"Unavailable is a provider fault", codes.Unavailable, "connection closed", outcomeOf(metrics.RequestOutcomeProviderFault)},
		{"ResourceExhausted is a throttle", codes.ResourceExhausted, "rate limit exceeded", outcomeOf(metrics.RequestOutcomeThrottled)},
		// NODE_DATA_NOT_HELD names no reason, so it is no not-found row: "cannot serve here".
		{"NotFound is cannot serve here", codes.NotFound, "block 17 not found", outcomeOf(metrics.RequestOutcomeCannotServe)},
		// UNAUTHENTICATED and PERMISSION_DENIED have no gRPC row yet (ticket 5132's status rules): they
		// read as unknown, and are counted so, until a row gives them a class.
		{"Unauthenticated has no row yet", codes.Unauthenticated, "invalid api key", outcomeOf(metrics.RequestOutcomeUnknown)},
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

// The router's own replies, each counted router:<code> (Part I R-D), a refusal of the client's own
// request router:REQUEST_REFUSED, and a cross-validated request not at all: R-D leaves it to
// smartrouter_cross_validation_*.
func TestCustomerOutcome_TheRoutersOwnReplies(t *testing.T) {
	pinNotConfigured := fmt.Errorf("%w: %w", routersession.SelectedProviderUnavailableError, routersession.SelectedProviderNotConfiguredError)
	for _, tc := range []struct {
		name    string
		outcome string // the relay_end outcome
		err     error
		result  *common.RelayResult
		want    customerOutcome
	}{
		{"a pin on a provider that cannot be asked", relayOutcomeRejectedBeforeDispatch, routersession.SelectedProviderUnavailableError, nil, outcomeOf(metrics.RequestOutcomeProviderUnavailable)},
		{"a pin on a name the router does not have", relayOutcomeRejectedBeforeDispatch, pinNotConfigured, nil, outcomeRefused},
		{"no provider in the pool", relayOutcomeRejectedBeforeDispatch, routersession.PairingListEmptyError, nil, outcomeOf(metrics.RequestOutcomeNoProviders)},
		{"every endpoint disabled", relayOutcomeRejectedBeforeDispatch, routersession.AllProviderEndpointsDisabledError, nil, outcomeOf(metrics.RequestOutcomeNoProviders)},
		{
			"cross-validation that cannot be staffed", relayOutcomeNoAnswer, errors.New("cross-validation failed"),
			&common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonInsufficientCapacity},
			customerOutcome{},
		},
		{
			"cross-validation whose providers disagree", relayOutcomeNoAnswer, errors.New("cross-validation failed"),
			&common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement},
			customerOutcome{},
		},
		{"headers the caller sent that the router cannot use", relayOutcomeRejectedBeforeDispatch, common.NewCallerRefusal("invalid cross-validation max-participants: must be a positive integer"), nil, outcomeRefused},
		{"a batch over the limit", relayOutcomeRejectedBeforeDispatch, chainlib.ErrBatchRequestSizeExceeded, nil, outcomeRefused},
		{"the budget ran out before a provider was asked", relayOutcomeRejectedBeforeDispatch, context.DeadlineExceeded, nil, outcomeOf(metrics.RequestOutcomeNoProviderAnswer)},
		{"no provider answered", relayOutcomeNoAnswer, errors.New("failed relay, insufficient results"), nil, outcomeOf(metrics.RequestOutcomeNoProviderAnswer)},
		{"the router's own machinery", relayOutcomeRouterError, routerFault{errors.New("lost the result")}, nil, outcomeOf(metrics.RequestOutcomeRouterFault)},
		{"a write that may have run", relayOutcomeWriteUnknown, &unclearWriteError{reason: "a node did not answer"}, nil, outcomeOf(metrics.RequestOutcomeOutcomeUnknown)},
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
		{"a 429 beats a 403", relayEndAttempts{attempt(http.StatusForbidden), attempt(http.StatusTooManyRequests)}, outcomeOf(metrics.RequestOutcomeThrottled)},
		{"a 403 alone refuses the router", relayEndAttempts{attempt(http.StatusForbidden)}, outcomeOf(metrics.RequestOutcomeAccessRefused)},
		{"an attempt with no status is no answer", relayEndAttempts{{transport: true}}, outcomeOf(metrics.RequestOutcomeNoProviderAnswer)},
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
		{"an error no row matches under a 500", outcomeNoRuleKnows, relayEndRead, counted{outcome: "provider_fault", notFound: "false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				relayEndNode{"node-a", relayEndReply(http.StatusInternalServerError, tc.reply, 0)},
				relayEndNode{"node-b", relayEndReply(http.StatusInternalServerError, tc.reply, 0)}))
			_, _, _ = counters.sendCounted(t, server, "", tc.body, http.MethodPost, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
			// Ticket test 5 and R-0.3: no provider failure metric moves for the caller's mistake, the
			// ones infra's provider-failing alert reads included.
			errored := counters.sum(t, "rpc_endpoint_total_errored", nil)
			failed := counters.sum(t, "smartrouter_requests_failed_total", nil)
			if tc.want.outcome == "caller_error" {
				require.Zero(t, errored, "a caller's mistake is no endpoint error")
				require.Zero(t, failed, "a caller's mistake is no provider's failed request")
				return
			}
			require.Positive(t, errored, "the control's provider fault is an endpoint error")
			require.Positive(t, failed, "and a provider's failed request")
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
		{"the pool emptied before any provider was asked", routersession.PairingListEmptyError, nil, outcomeOf(metrics.RequestOutcomeNoProviders)},
		{"the pool emptied after a provider was asked", routersession.PairingListEmptyError, sent, outcomeOf(metrics.RequestOutcomeNoProviderAnswer)},
		{"every endpoint disabled after a provider was asked", routersession.AllProviderEndpointsDisabledError, sent, outcomeOf(metrics.RequestOutcomeNoProviderAnswer)},
		{"every provider too far behind, after a provider was asked", routersession.ConsistencyPreValidationError, sent, outcomeOf(metrics.RequestOutcomeNoProviderAnswer)},
		{"the pool emptied after an attempt that was never sent", routersession.PairingListEmptyError, notSent, outcomeOf(metrics.RequestOutcomeNoProviders)},
		// A JSON gRPC request the router could build for no provider says itself that no node got it.
		{"a gRPC request built for no provider", common.GRPCRequestNotSentError, notSent, outcomeOf(metrics.RequestOutcomeNoProviders)},
		{"a pinned provider that already failed this request", routersession.SelectedProviderAlreadyFailedError, sent, outcomeOf(metrics.RequestOutcomeProviderUnavailable)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := &relayEnd{outcome: relayOutcomeNoAnswer, attempts: tc.attempts}
			require.Equal(t, tc.want, customerOutcomeOf(relayEndInput{err: tc.err, cause: tc.err}, end, nil))
			// The counter and the reply name the failure alike.
			code := chainlib.NotServedRouterReplyCode(tc.err, len(tc.attempts) == tc.attempts.notSent())
			require.Equal(t, metrics.RequestOutcome("router:"+code.Name), tc.want.outcome)
		})
	}
}

// A write every copy answers "already known" is accepted (ticket 5242; Part I R-L point 4): the client
// gets Router-Write-Outcome: accepted, and R-D counts it answer, not the caller's error ("On a write,
// 'already known' counts as answer: the write was accepted").
func TestCustomerOutcome_AnAcceptedWriteIsAnAnswer(t *testing.T) {
	rand.InitRandomSeed()
	const alreadyKnown = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}`
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, evmJSONRPCTestParsers(t)["ETH1"],
		relayEndNode{"node-a", relayEndReply(http.StatusOK, alreadyKnown, 0)}, relayEndNode{"node-b", relayEndReply(http.StatusOK, alreadyKnown, 0)}))
	_, _, err := counters.sendCounted(t, server, "", rywSendRawTx(rywGethVectors[4].raw), http.MethodPost, outcomeEthWaitShort)
	require.NoError(t, err)
	counters.requireCountedOnce(t, counted{outcome: "answer", notFound: "false"})
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"write": "true", "write_outcome": "accepted"}))
}

// A request that ends at its caller's own deadline (a gRPC client's grpc-timeout, which the gRPC
// listener records with common.WithCallerDeadline; D10) is the client gone, as a hang-up is: R-D
// counts it client_gone="true", outside the success rate, never as the router's failure.
func TestCustomerOutcome_ACallersOwnDeadlineIsTheClientGone(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndSilent}, relayEndNode{"node-b", relayEndSilent}))
	analytics := metrics.NewRelayAnalytics("acme", "ETH1", spectypes.APIInterfaceJsonRPC)
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), utils.GenerateUniqueIdentifier()), 400*time.Millisecond)
	defer cancel()
	ctx = common.WithCallerDeadline(ctx) // as chainlib/grpc.go does with the call's context
	_, err := server.SendRelay(ctx, "", relayEndRead, http.MethodPost, "acme", "", analytics, nil)
	require.Error(t, err)
	counters.logs.AddMetricForHttp(analytics, err, nil)
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "exactly one request counted")
	require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"client_gone": "true"}),
		"the caller's own deadline is the client gone")
}

// The request counts the reply the client got (Part I R-D), by the verdict the router gave that reply.
// When every provider answered with an error status, the relay processor picks the reply by each
// attempt's own verdict (Part I R-K). Here both are C5: a 503 page, and a 500 whose "execution
// reverted" under -32000 the router reads by its status (callersMistake: wording decides only through
// a chain row). Whichever the client gets, the request is a provider fault, not the caller's error a
// fresh read of the 500's body would make it.
func TestCustomerOutcome_CountsTheUpstreamReplyTheClientGot(t *testing.T) {
	rand.InitRandomSeed()
	const revertedByText = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"execution reverted"}}`
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusInternalServerError, revertedByText, 0)},
		relayEndNode{"node-b", relayEndReply(http.StatusServiceUnavailable, outcomeServiceBusy, 0)}))
	_, result, _ := counters.sendCounted(t, server, "", outcomeEthCall, http.MethodPost, outcomeEthWaitShort)
	require.NotNil(t, result)
	require.NotNil(t, result.ClientFacing, "the client gets an upstream's reply")
	require.GreaterOrEqual(t, result.ClientFacing.UpstreamStatus, http.StatusInternalServerError)
	counters.requireCountedOnce(t, counted{outcome: "provider_fault", notFound: "false"})
}

// The counter reads its write_outcome label from the reply's Router-Write-Outcome header
// (replyWriteOutcome), so its values are the header's: one name each, spelled once per package and
// held equal here, since a value the counter does not list is counted as none.
func TestCustomerOutcome_WriteOutcomeLabelsAreTheHeadersValues(t *testing.T) {
	for header, label := range map[string]string{
		writeOutcomeAccepted: metrics.WriteOutcomeAccepted,
		writeOutcomeRejected: metrics.WriteOutcomeRejected,
		writeOutcomeNotSent:  metrics.WriteOutcomeNotSent,
		writeOutcomeUnknown:  metrics.WriteOutcomeUnknown,
	} {
		require.Equal(t, header, label)
	}
}
