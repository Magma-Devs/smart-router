package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/qos"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaycoretest"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// bitcoindError is the reply bitcoind sends a JSON-RPC 1.0 request it refuses, under HTTP 500.
func bitcoindError(code int, message string) string {
	return fmt.Sprintf(`{"result":null,"error":{"code":%d,"message":%q},"id":1}`, code, message)
}

// The requests MAG-5674's replies answer, and the replies, as bitcoind sends them.
const (
	sendUndecodableTx   = `{"jsonrpc":"1.0","id":1,"method":"sendrawtransaction","params":["00"]}`
	decodeUndecodableTx = `{"jsonrpc":"1.0","id":1,"method":"decoderawtransaction","params":["00"]}`
	getBlockHashOfText  = `{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":["abc"]}`
	verifyMessageBadKey = `{"jsonrpc":"1.0","id":1,"method":"verifymessage","params":["not-an-address","c2ln","msg"]}`
	getBlockHeaderBad   = `{"jsonrpc":"1.0","id":1,"method":"getblockheader","params":["00",true]}`
	getBlockHash        = `{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[700]}`
	sendTx              = `{"jsonrpc":"1.0","id":1,"method":"sendrawtransaction","params":["0200000001ab"]}`
)

var (
	txDecodeFailed      = bitcoindError(-22, "TX decode failed")
	stringNotNumber     = bitcoindError(-3, "JSON value of type string is not of expected type number")
	invalidAddress      = bitcoindError(-5, "Invalid address")
	invalidParams       = bitcoindError(-32602, "Only one of address and nodeid should be provided.")
	bitcoindInternalErr = bitcoindError(-32603, "internal error")
	// A rate limit, as a proxy in front of the node sends it.
	rateLimit = bitcoindError(-32090, "Too many requests")
)

// MAG-5674: which JSON-RPC 5xx the session release reads as the answer in its body, and with which
// flags. Each error is the sender's own: the status error, classified and wrapped.
func TestAnswerInsideStatusError(t *testing.T) {
	senderErr := func(family common.ChainFamily, status int, body string) error {
		return classifyAndWrap(&routersession.HTTPStatusError{
			StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Body: []byte(body),
		}, family, common.TransportJsonRPC)
	}
	btc, evm := common.ChainFamilyBitcoin, common.ChainFamilyEVM
	type answer struct{ nonRetryable, dataScope, capability, rateLimited bool }
	for _, tc := range []struct {
		name   string
		family common.ChainFamily
		err    error
		want   *answer // nil: the release reads the error, a failure
	}{
		{"bitcoind -22 inside a 500", btc, senderErr(btc, 500, txDecodeFailed), &answer{nonRetryable: true}},
		{"bitcoind -3 inside a 500", btc, senderErr(btc, 500, stringNotNumber), &answer{dataScope: true}},
		{"bitcoind -5 invalid address inside a 500", btc, senderErr(btc, 500, invalidAddress), &answer{nonRetryable: true}},
		{"-32602 inside a 500", btc, senderErr(btc, 500, invalidParams), &answer{nonRetryable: true}},
		{"a method this node lacks inside a 500", btc, senderErr(btc, 500, bitcoindError(-32601, "Method not found")), &answer{capability: true}},
		{"a not-found body inside a 503", evm, senderErr(evm, 503, `{"jsonrpc":"2.0","id":1,"error":{"code":-32001,"message":"block not found"}}`), &answer{dataScope: true}},
		// bitcoind's -8 and -5 data-scope rows, inside the 500 bitcoind answers a JSON-RPC 1.0 request with.
		{"bitcoind -8 inside a 500", btc, senderErr(btc, 500, bitcoindError(-8, "Block height out of range")), &answer{dataScope: true}},
		{"bitcoind -5 not found inside a 500", btc, senderErr(btc, 500, bitcoindError(-5, "Transaction not in mempool")), &answer{dataScope: true}},
		{"a rate limit inside a 503", evm, senderErr(evm, 503, `{"jsonrpc":"2.0","id":1,"error":{"code":-32090,"message":"Too many requests"}}`), &answer{rateLimited: true}},

		{"an internal error inside a 500", btc, senderErr(btc, 500, bitcoindInternalErr), nil},
		{"a code no row knows inside a 500", btc, senderErr(btc, 500, bitcoindError(-12345, "something undocumented")), nil},
		// No status row reads a 599, so the verdict is UNKNOWN_ERROR, which no row explains either.
		{"a code no row knows inside a 599", btc, senderErr(btc, 599, bitcoindError(-12345, "something undocumented")), nil},
		// The -8 row is Bitcoin's: on an EVM chain no row reads it, and the 500 decides.
		{"bitcoind's -8 on an EVM chain inside a 500", evm, senderErr(evm, 500, `{"jsonrpc":"2.0","id":1,"error":{"code":-8,"message":"Block height out of range"}}`), nil},
		{"a gateway's own page", evm, senderErr(evm, 502, `<html>Bad Gateway</html>`), nil},
		{"a 500 with no body", btc, senderErr(btc, 500, ``), nil},
		{"the status error relayInnerDirect makes for a REST 5xx", btc, httpStatusRelayError(500, &pairingtypes.RelayReply{Data: []byte(txDecodeFailed)}), nil},
		{"a 429, read by its status alone", btc, httpStatusRelayError(429, &pairingtypes.RelayReply{Data: []byte(invalidParams)}), nil},
		{"a transport error", btc, classifyAndWrap(errors.New("connection reset by peer"), btc, common.TransportJsonRPC), nil},
		{"no error", btc, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			released, status := answerInsideStatusError(tc.err, common.FamilyScope(tc.family))
			if tc.want == nil {
				require.Nil(t, released)
				require.Zero(t, status)
				return
			}
			require.NotNil(t, released)
			require.Same(t, healthVerdictIn(tc.err, common.FamilyScope(tc.family), common.TransportJsonRPC), released.Verdict, "the body's verdict")
			got := released.Result
			var httpErr *routersession.HTTPStatusError
			require.True(t, errors.As(tc.err, &httpErr))
			require.Equal(t, httpErr.StatusCode, status, "the 5xx's own status, for the release's reason")
			require.Equal(t, http.StatusOK, got.StatusCode, "read as inside a 2xx")
			require.True(t, got.IsNodeError)
			require.False(t, got.IsNodeAtFault)
			require.Equal(t, *tc.want, answer{got.IsNonRetryable, got.IsDataScope, got.IsNodeCapability, got.IsRateLimited})
		})
	}
}

// directRelayScore is what one direct relay left behind for a provider: the optimizer's samples, the
// session's consecutive-error streak, which starts at 1, the endpoint's strikes, and whether the
// endpoint is held off for a rate limit.
type directRelayScore struct {
	successes, failures, syncs int32
	streak                     int
	strikes                    uint64
	heldOff                    bool
}

// providerSampleSpy counts the samples the session manager hands the optimizer, per provider, and
// forwards them to the real one.
type providerSampleSpy struct {
	*provideroptimizer.ProviderOptimizer
	mu      sync.Mutex
	samples map[string]directRelayScore
}

func (s *providerSampleSpy) count(provider string, add func(*directRelayScore)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	score := s.samples[provider]
	add(&score)
	s.samples[provider] = score
}

func (s *providerSampleSpy) of(provider string) directRelayScore {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.samples[provider]
}

func (s *providerSampleSpy) AppendRelayData(provider string, latency time.Duration, cu, syncBlock uint64) {
	s.count(provider, func(score *directRelayScore) { score.successes++ })
	s.ProviderOptimizer.AppendRelayData(provider, latency, cu, syncBlock)
}

func (s *providerSampleSpy) AppendRelayDataConsensus(provider string, latency time.Duration, cu, syncBlock uint64, syncRef provideroptimizer.SyncReference) {
	s.count(provider, func(score *directRelayScore) { score.successes++ })
	s.ProviderOptimizer.AppendRelayDataConsensus(provider, latency, cu, syncBlock, syncRef)
}

func (s *providerSampleSpy) AppendRelayFailure(provider string) {
	s.count(provider, func(score *directRelayScore) { score.failures++ })
	s.ProviderOptimizer.AppendRelayFailure(provider)
}

func (s *providerSampleSpy) AppendSyncData(provider string, syncBlock uint64, syncRef provideroptimizer.SyncReference) {
	s.count(provider, func(score *directRelayScore) { score.syncs++ })
	s.ProviderOptimizer.AppendSyncData(provider, syncBlock, syncRef)
}

// selectionStateMachine is budgetCallSiteStateMachine under a given selection: a write's is Stateful.
type selectionStateMachine struct {
	budgetCallSiteStateMachine
	selection relaycore.Selection
}

func (m *selectionStateMachine) GetSelection() relaycore.Selection { return m.selection }

// bitcoindUpstream is how one provider's upstream answers every request: with status and reply. With
// afterAnAcceptance it answers only once the relay processor holds another provider's success, so
// its reply comes after another provider accepted the write.
type bitcoindUpstream struct {
	status            int
	reply             string
	afterAnAcceptance bool
}

// scoreOneBitcoindRelay sends request through the real dispatcher to one BTC provider whose upstream
// answers every request with status and reply, and returns what the session release recorded.
func scoreOneBitcoindRelay(t *testing.T, request string, status int, reply string) directRelayScore {
	t.Helper()
	return scoreBitcoindRelay(t, request, relaycore.Stateless, bitcoindUpstream{status: status, reply: reply})[0]
}

// scoreBitcoindRelay sends request through the real dispatcher under selection, to one BTC provider
// per upstream at once, and returns what the session release recorded for each provider, in order.
func scoreBitcoindRelay(t *testing.T, request string, selection relaycore.Selection, upstreams ...bitcoindUpstream) []directRelayScore {
	t.Helper()
	ctx := context.Background()
	const chainID = "BTC"
	holdoffs := withFreshRelayHoldoff(t)
	// The relay processor, made below, for the upstreams that answer after an acceptance.
	var processor atomic.Pointer[relaycore.RelayProcessor]

	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(
		ctx, chainID, spectypes.APIInterfaceJsonRPC,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
		nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	body := []byte(request)
	chainMsg, err := chainParser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(ctx, http.MethodPost, "", body, 0, 16, "jsonrpc",
		chainMsg.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
	protocolMsg := chainlib.NewProtocolMessage(chainMsg, nil, relayData, "test", "1.2.3.4")

	type provider struct {
		address  string
		session  *routersession.SingleConsumerSession
		endpoint *routersession.Endpoint
	}
	providers := make([]provider, 0, len(upstreams))
	sessions := routersession.ConsumerSessionsMap{}
	for i, answer := range upstreams {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if answer.afterAnAcceptance {
				waitForAnAcceptance(&processor)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(answer.status)
			_, _ = w.Write([]byte(answer.reply))
		}))
		t.Cleanup(upstream.Close)
		// A known tip for the endpoint, so a sync sample has something to report.
		seedEndpointTip(chainID, "jsonrpc", upstream.URL, 700)
		t.Cleanup(func() { endpointtip.Default().Remove(endpointtip.Key(chainID, "jsonrpc", upstream.URL)) })

		address := fmt.Sprintf("provider-%d@btc", i)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL}
		directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		session := &routersession.SingleConsumerSession{
			Parent: &routersession.ConsumerSessionsWithProvider{
				PublicAddress: address,
				Endpoints:     []*routersession.Endpoint{endpoint},
			},
			Connection: &routersession.DirectRPCSessionConnection{
				DirectConnection: directConn,
				EndpointAddress:  upstream.URL,
				Endpoint:         endpoint,
			},
			QoSManager: qos.NewQoSManager(),
		}
		_, ok := session.TryUseSession()
		require.True(t, ok, "setup: failed to lock session")
		session.ConsecutiveErrors = []error{errors.New("an earlier failure")}
		sessions[address] = &routersession.SessionInfo{Session: session}
		providers = append(providers, provider{address: address, session: session, endpoint: endpoint})
	}

	usedProviders := routersession.NewUsedProviders(nil)
	usedProviders.AddUsed(sessions, nil)
	for _, p := range providers {
		require.NoError(t, p.session.SetUsageForSession(0, nil, usedProviders, routersession.NewRouterKey(nil)))
	}

	spy := &providerSampleSpy{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID),
		samples:           map[string]directRelayScore{},
	}
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: "jsonrpc"}
	rpcss := &RPCSmartRouterServer{
		listenEndpoint:    rpcEndpoint,
		chainParser:       chainParser,
		consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
		sessionManager: routersession.NewConsumerSessionManager(rpcEndpoint, spy, nil, "test-router",
			routersession.NewActiveSubscriptionProvidersStorage()),
	}

	sm := &selectionStateMachine{
		budgetCallSiteStateMachine: budgetCallSiteStateMachine{usedProviders: usedProviders, protocolMessage: protocolMsg},
		selection:                  selection,
	}
	relayProcessor := relaycore.NewRelayProcessor(ctx, nil, &relaycoretest.RelayProcessorMetricsMock{}, &relaycoretest.RelayProcessorMetricsMock{}, sm)
	processor.Store(relayProcessor)
	require.NoError(t, rpcss.sendRelayToDirectEndpoints(ctx, sessions, protocolMsg, relayProcessor, nil, nil, common.CacheLookupReport{}))

	waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Second)
	defer cancelWait()
	relayProcessor.WaitForResults(waitCtx)

	scores := make([]directRelayScore, len(providers))
	for i, p := range providers {
		// Holding the lock again means the dispatcher has released the session, and any optimizer
		// sample it records has already been handed off.
		require.Eventually(t, func() bool {
			_, ok := p.session.TryUseSession()
			return ok
		}, 5*time.Second, 10*time.Millisecond, "the dispatcher never released %s's session", p.address)
		scores[i].streak = len(p.session.ConsecutiveErrors)
		p.session.Free(nil)
	}

	// Samples are handed off asynchronously; give them time to land.
	time.Sleep(200 * time.Millisecond)
	for i, p := range providers {
		samples := spy.of(p.address)
		scores[i].successes, scores[i].failures, scores[i].syncs = samples.successes, samples.failures, samples.syncs
		scores[i].strikes = p.endpoint.ConnectionRefusals
		scores[i].heldOff = holdoffs.HeldOff(rpcss.holdoffProviderKey(p.address), p.endpoint.NetworkAddress)
	}
	return scores
}

// waitForAnAcceptance returns once the relay processor holds a success, or after 5 s.
func waitForAnAcceptance(processor *atomic.Pointer[relaycore.RelayProcessor]) {
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if relayProcessor := processor.Load(); relayProcessor != nil {
			if accepted, _, _, _ := relayProcessor.GetResults(); accepted > 0 {
				return
			}
		}
	}
}

// MAG-5674: bitcoind sends every error to a JSON-RPC 1.0 request under HTTP 500, and the same reply
// inside a 200 to a JSON-RPC 2.0 one. A reply the endpoint is not at fault for now scores the same
// either way, through the real dispatcher: an answer is a success, which ends the error streak, and
// a reply that this node cannot serve the request scores on sync only. A reply that is the node's
// fault stays a failure and a strike under both.
func TestAStatusErrorAnswerScoresAsTheSameAnswerInsideA2xx(t *testing.T) {
	success := directRelayScore{successes: 1, streak: 0}
	// sendrawtransaction is a hanging api, which never gives the optimizer a latency sample.
	writeSuccess := directRelayScore{streak: 0}
	syncOnly := directRelayScore{syncs: 1, streak: 1}
	// A rate limit is neither: no sample either way, the streak as it was, and a hold-off.
	rateLimited := directRelayScore{streak: 1, heldOff: true}
	failure := directRelayScore{failures: 1, streak: 2, strikes: 1}
	for _, tc := range []struct {
		name    string
		request string
		status  int // the 5xx the reply comes inside; 500 when zero
		reply   string
		want    directRelayScore
	}{
		{"a transaction that does not decode (-22)", sendUndecodableTx, 0, txDecodeFailed, writeSuccess},
		{"a parameter of the wrong type (-3)", getBlockHashOfText, 0, stringNotNumber, syncOnly},
		{"an invalid address (-5)", verifyMessageBadKey, 0, invalidAddress, success},
		{"invalid params (-32602)", getBlockHeaderBad, 0, invalidParams, success},
		{"a rate limit (429) inside a 503", getBlockHash, http.StatusServiceUnavailable, rateLimit, rateLimited},
		{"control: an internal error (-32603)", getBlockHashOfText, 0, bitcoindInternalErr, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := tc.status
			if status == 0 {
				status = http.StatusInternalServerError
			}
			inside5xx := scoreOneBitcoindRelay(t, tc.request, status, tc.reply)
			inside200 := scoreOneBitcoindRelay(t, tc.request, http.StatusOK, tc.reply)

			require.Equal(t, tc.want, inside5xx, "inside a %d", status)
			require.Equal(t, inside200, inside5xx, "the same reply scores the same inside a 200 and a %d", status)
		})
	}
}

// Requests and replies on chains other than Bitcoin, as their nodes send them.
const (
	ethGetLogsWideRange   = `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x1","toBlock":"0x989680"}]}`
	ethTooManyLogs        = `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"query returned more than 10000 results"}}`
	ethSendRawTx          = `{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f86c0180843b9aca00825208940000000000000000000000000000000000000001880de0b6b3a764000080c0"]}`
	ethTxPoolFull         = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"txpool is full"}}`
	cometBFTBroadcastTx   = `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_sync","params":{"tx":"AQID"}}`
	cometBFTCommitTx      = `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_commit","params":{"tx":"AQID"}}`
	cometBFTMempoolFull   = `mempool is full: number of txs 5000 (max: 5000), total txs bytes 1048576 (max: 1073741824)`
	cometBFTCommitTimeout = `timed out waiting for tx to be included in a block`
	// CometBFT's broadcast_tx_commit refuses with the WebSocket subscribe's words before it sends
	// the transaction.
	cometBFTClientSubscriptionLimit = `max_subscriptions_per_client 5 reached`
)

// MAG-5674: a 5xx whose body is a request or data answer counts as the same reply inside a 200
// does, through the real relay loop: each attempt counts as served in the per-endpoint attempt
// series (smartrouter_requests_success_total, rpc_endpoint_total_relays_serviced) and none as
// failed, and the node-error count (smartrouter_node_errors_total and the router's own tally) moves
// as it does for the 200: by one per attempt, and not at all for the caller's mistake.
func TestAStatusErrorAnswerCountsAsTheSameAnswerInsideA2xx(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		chainID string // BTC when empty
		request string
		status  int // the 5xx the reply comes inside; 500 when zero
		reply   string
	}{
		{name: "a raw transaction that does not decode (-22)", request: decodeUndecodableTx, reply: txDecodeFailed},
		{name: "a write that does not decode (-22)", request: sendUndecodableTx, reply: txDecodeFailed},
		{name: "a parameter of the wrong type (-3)", request: getBlockHashOfText, reply: stringNotNumber},
		{name: "an invalid address (-5)", request: verifyMessageBadKey, reply: invalidAddress},
		{name: "no transaction index (-5)", request: bitcoindGetRawTransaction, reply: bitcoindNoTxIndex},
		{name: "a height past the tip (-8)", request: bitcoindGetBlockHashNegated, reply: bitcoindHeightOutOfRange},
		{name: "invalid params (-32602)", request: getBlockHeaderBad, reply: invalidParams},
		{name: "a method this node lacks (-32601)", request: getBlockHash, reply: bitcoindError(-32601, "Method not found")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainID, status := tc.chainID, tc.status
			if chainID == "" {
				chainID = "BTC"
			}
			if status == 0 {
				status = http.StatusInternalServerError
			}
			in5xx := countAttempts(t, chainID, spectypes.APIInterfaceJsonRPC, tc.request, status, tc.reply)
			in200 := countAttempts(t, chainID, spectypes.APIInterfaceJsonRPC, tc.request, http.StatusOK, tc.reply)

			require.Positive(t, in5xx.hits)
			require.Equal(t, float64(in5xx.hits), in5xx.served, "inside a %d, each attempt counts as served", status)
			require.Zero(t, in5xx.failed, "inside a %d, no attempt counts as failed", status)
			require.Equal(t, in200, in5xx, "every count moves the same inside a 200 and a %d", status)
		})
	}
}

// The other side: a 5xx whose body is the node's fault, or an answer that is not about the request
// or the data it names, counts as before: each attempt counts as failed, none as served, and none
// as a node error. That holds for the node out of capacity or timed out, for the node refusing the
// router, for the node's own state, and for a verdict that cannot tell which it is, such as the
// -32005 every non-Solana chain reads as NODE_LIMIT_EXCEEDED whatever its text.
func TestAStatusErrorThatIsNotARequestOrDataAnswerCountsAsBefore(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name         string
		chainID      string // BTC when empty
		apiInterface string // JSON-RPC when empty
		request      string // getblockhash when empty
		status       int
		reply        string
		// servedInside200: the same reply inside a 200 counts each attempt as served and as a node
		// error.
		servedInside200 bool
	}{
		{name: "an internal error (-32603)", status: http.StatusInternalServerError, reply: bitcoindInternalErr},
		{name: "a node still warming up (-28)", status: http.StatusInternalServerError, reply: bitcoindError(-28, "Loading block index...")},
		{name: "a code no row knows", status: http.StatusInternalServerError, reply: bitcoindError(-12345, "something undocumented")},
		{name: "a rate limit inside a 503 (-32090)", status: http.StatusServiceUnavailable, reply: rateLimit},
		{name: "a request limit reached inside a 503 (-32007)", status: http.StatusServiceUnavailable, reply: bitcoindError(-32007, "100/second request limit reached")},
		{name: "a request timeout inside a 504 (-32002)", status: http.StatusGatewayTimeout, reply: bitcoindError(-32002, "request timed out")},
		{name: "a full txpool inside a 503", chainID: "ETH1", request: ethSendRawTx, status: http.StatusServiceUnavailable, reply: ethTxPoolFull},
		{
			name: "a full CometBFT mempool inside a 500", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC,
			request: cometBFTBroadcastTx, status: http.StatusInternalServerError, reply: cometBFTInternalError(cometBFTMempoolFull),
		},
		{
			name: "a CometBFT commit timeout inside a 500", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC,
			request: cometBFTCommitTx, status: http.StatusInternalServerError, reply: cometBFTInternalError(cometBFTCommitTimeout),
		},
		{
			name: "a CometBFT client's subscription limit inside a 500", chainID: "COSMOSHUB", apiInterface: spectypes.APIInterfaceTendermintRPC,
			request: cometBFTCommitTx, status: http.StatusInternalServerError, reply: cometBFTInternalError(cometBFTClientSubscriptionLimit),
		},
		{name: "the node's own wallet without the funds (-6)", status: http.StatusInternalServerError, reply: bitcoindError(-6, "Insufficient funds")},
		{
			name: "an eth_getLogs range over the node's limit (-32005) inside a 503", chainID: "ETH1", request: ethGetLogsWideRange,
			status: http.StatusServiceUnavailable, reply: ethTooManyLogs, servedInside200: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainID, apiInterface, request := tc.chainID, tc.apiInterface, tc.request
			if chainID == "" {
				chainID = "BTC"
			}
			if apiInterface == "" {
				apiInterface = spectypes.APIInterfaceJsonRPC
			}
			if request == "" {
				request = getBlockHash
			}
			got := countAttempts(t, chainID, apiInterface, request, tc.status, tc.reply)

			require.Positive(t, got.hits)
			require.Equal(t, attemptCount{hits: got.hits, failed: float64(got.hits)}, got,
				"each attempt counts as failed, none as served, and no node error")
			if tc.servedInside200 {
				in200 := countAttempts(t, chainID, apiInterface, request, http.StatusOK, tc.reply)
				require.Positive(t, in200.hits)
				require.Equal(t, [5]float64{1, 0, 1, 1, 1}, in200.perAttempt(),
					"inside a 200, each attempt counts as served and as a node error")
			}
		})
	}
}

// attemptCount is what one request moved on a fresh router whose three providers all answer alike.
type attemptCount struct {
	hits       int64   // requests the providers got
	served     float64 // smartrouter_requests_success_total
	failed     float64 // smartrouter_requests_failed_total
	serviced   float64 // rpc_endpoint_total_relays_serviced
	nodeErrors float64 // smartrouter_node_errors_total
	tallied    uint64  // node errors on the router's own tally
}

// perAttempt is each count divided by the attempts.
func (c attemptCount) perAttempt() [5]float64 {
	hits := float64(c.hits)
	return [5]float64{c.served / hits, c.failed / hits, c.serviced / hits, c.nodeErrors / hits, float64(c.tallied) / hits}
}

// countAttempts sends request to a fresh router for chainID on apiInterface, whose three providers
// all answer with status and reply, and returns what that moved. The metrics registry is
// process-wide, so each count is the difference of two readings.
func countAttempts(t *testing.T, chainID, apiInterface, request string, status int, reply string) attemptCount {
	t.Helper()
	server, providerHits, _ := threeProviderRouterOn(t, chainID, apiInterface, newScoringSpy(chainID), func(int64) upstreamReply {
		return upstreamReply{status, reply}
	})
	logs, err := metrics.NewRPCConsumerLogs(server.smartRouterEndpointMetrics, nil, nil)
	require.NoError(t, err)
	server.rpcSmartRouterLogs = logs
	server.relayErrors = relaycore.NewRelayErrorTally()
	spec := map[string]string{"spec": chainID}
	read := func() attemptCount {
		served, failed := attemptCounts(t, chainID)
		return attemptCount{
			served:     served,
			failed:     failed,
			serviced:   gatherCounter(t, "rpc_endpoint_total_relays_serviced", spec),
			nodeErrors: gatherCounter(t, "smartrouter_node_errors_total", spec),
		}
	}
	before := read()
	_, _, _ = sendThroughRouter(t, server, chainID, request)
	after := read()
	var tallied uint64
	for _, count := range server.relayErrors.Counts() {
		tallied += count.NodeErrors
	}
	return attemptCount{
		hits:       providerHits.Load(),
		served:     after.served - before.served,
		failed:     after.failed - before.failed,
		serviced:   after.serviced - before.serviced,
		nodeErrors: after.nodeErrors - before.nodeErrors,
		tallied:    tallied,
	}
}

// A write that one provider accepts while another refuses: the refusal is about the transaction, not
// the refuser (lostBroadcastRejection), so its release scores nothing either way, inside a 500 as
// inside a 200: no sample, no strike, and the refuser's error streak stays as it was. The acceptor's
// answer ends its own streak, with no latency sample, as sendrawtransaction is a hanging api.
func TestARefusalOfAWriteAnotherProviderAcceptedScoresNothingInsideA500(t *testing.T) {
	accepts := bitcoindUpstream{status: http.StatusOK, reply: `{"result":"9f4c1b0e8d7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c","error":null,"id":1}`}
	for _, status := range []int{http.StatusInternalServerError, http.StatusOK} {
		t.Run(fmt.Sprintf("the refusal inside a %d", status), func(t *testing.T) {
			refuses := bitcoindUpstream{status: status, reply: bitcoindError(-26, "min relay fee not met"), afterAnAcceptance: true}

			scores := scoreBitcoindRelay(t, sendTx, relaycore.Stateful, accepts, refuses)

			require.Equal(t, directRelayScore{streak: 0}, scores[0], "the acceptor")
			require.Equal(t, directRelayScore{streak: 1}, scores[1], "the refuser: released with no score either way")
		})
	}
}

// newBitcoindBurstServer builds a BTC router whose providers all answer every request with status and
// reply, through the real session manager, the real optimizer (behind a spy) and the real relay loop.
func newBitcoindBurstServer(t *testing.T, chainParser chainlib.ChainParser, providers int, status int, reply string) (*RPCSmartRouterServer, []*routersession.Endpoint, *scoringSpyOptimizer, *atomic.Int64) {
	t.Helper()
	return newBitcoindServerWithBackup(t, chainParser, providers, status, reply, nil)
}

// newBitcoindServerWithBackup is newBitcoindBurstServer with one more provider in the backup tier,
// answering every request with backup, when backup is not nil. Its endpoint is the last one.
func newBitcoindServerWithBackup(t *testing.T, chainParser chainlib.ChainParser, providers int, status int, reply string, backup *upstreamReply) (*RPCSmartRouterServer, []*routersession.Endpoint, *scoringSpyOptimizer, *atomic.Int64) {
	t.Helper()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "BTC", ApiInterface: spectypes.APIInterfaceJsonRPC}
	spy := &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "BTC"),
	}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, spy, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())

	hits := &atomic.Int64{}
	pairing := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	backups := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	endpoints := make([]*routersession.Endpoint, 0, providers+1)
	all := providers
	if backup != nil {
		all++
	}
	for i := range all {
		answerStatus, answer := status, reply
		if i >= providers {
			answerStatus, answer = backup.status, backup.body
		}
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(answerStatus)
			_, _ = w.Write([]byte(answer))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider(fmt.Sprintf("btc-%d", i), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		if i < providers {
			pairing[uint64(i)] = provider
		} else {
			backups[uint64(i)] = provider
		}
		endpoints = append(endpoints, endpoint)
	}
	require.NoError(t, csm.UpdateAllProviders(1, pairing, backups))

	return &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}, endpoints, spy, hits
}

// MAG-5674's done-when, through the whole relay: a burst of each request bitcoind refuses with a
// reply the endpoint is not at fault for leaves every endpoint enabled with no strike, every
// provider in rotation, and no failure sample in the optimizer. The burst is longer than both
// --bench-after's default (50 strikes) and the 16 consecutive errors that block a provider. The
// control shows the harness sees a strike when the reply is the node's fault.
func TestABurstOfBitcoindRefusalsLeavesEveryProviderOn(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "BTC", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	const providers, burst = 3, 60
	for _, tc := range []struct {
		name    string
		request string
		reply   string
	}{
		{"sendrawtransaction that does not decode (-22, a write to every provider)", sendUndecodableTx, txDecodeFailed},
		{"getblockhash of a string (-3)", getBlockHashOfText, stringNotNumber},
		{"verifymessage with an invalid address (-5)", verifyMessageBadKey, invalidAddress},
		{"invalid params (-32602)", getBlockHeaderBad, invalidParams},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, endpoints, spy, hits := newBitcoindBurstServer(t, chainParser, providers, http.StatusInternalServerError, tc.reply)

			for range burst {
				_, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(tc.request))
				require.Error(t, sendErr, "every provider refuses the request")
			}

			require.GreaterOrEqual(t, hits.Load(), int64(burst), "every request reached an upstream")
			for _, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %s switched off", endpoint.NetworkAddress)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %s took a strike", endpoint.NetworkAddress)
			}
			snapshot := server.sessionManager.ProviderRoutingSnapshot()
			require.Empty(t, snapshot.Blocked, "a provider was blocked")
			require.Len(t, snapshot.ValidAddresses, providers, "every provider stays in rotation")
			require.Zero(t, spy.failures.Load(), "a provider took an availability failure")
		})
	}

	// The node's own fault counts once another provider answers the same read, so a backup answers
	// the control's reads.
	t.Run("control: an internal error is a strike", func(t *testing.T) {
		answer := upstreamReply{http.StatusOK, `{"result":"000000000000000000000000000000000000000000000000000000000000beef","error":null,"id":1}`}
		server, endpoints, _, _ := newBitcoindServerWithBackup(t, chainParser, providers, http.StatusInternalServerError, bitcoindInternalErr, &answer)

		for range 5 {
			_, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(getBlockHashOfText))
			require.NoError(t, sendErr, "the backup answers")
		}

		var strikes uint64
		for _, endpoint := range endpoints[:providers] {
			strikes += endpoint.ConnectionRefusals
		}
		require.Positive(t, strikes, "the node's own fault still counts against it")
		require.Zero(t, endpoints[providers].ConnectionRefusals, "the backup that answered is not counted")
	})
}
