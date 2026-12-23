package relaycore

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// newHookedProcessor builds a processor for one request on specChain's apiInterface, asked of two
// providers, on the chain chainID names, whose context carries a not-found answer hook that records
// the providers it is called with. The protocol message carries the request's body and url, as the
// router's (relayprotocol.NewRelayData). endRequest cancels that context, as ProcessRelaySend does
// when it returns.
func newHookedProcessor(t *testing.T, specChain, apiInterface, chainID, url, body, method string, selection Selection) (rp *RelayProcessor, calls *hookCalls, endRequest func()) {
	t.Helper()
	calls = &hookCalls{}
	ctx, endRequest := context.WithCancel(WithNotFoundAnswerHook(context.Background(), calls.hear))
	t.Cleanup(endRequest)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, specChain, apiInterface, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg(url, []byte(body), method, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	usedProviders := routersession.NewUsedProviders(nil)
	rp = NewRelayProcessor(ctx, nil, RelayProcessorMetrics, &RelayProcessorMetricsMock{ChainID: chainID, APIInterface: apiInterface},
		newMockRelayStateMachineWithSelection(chainlib.NewProtocolMessage(chainMsg, nil, &pairingtypes.RelayPrivateData{Data: []byte(body), ApiUrl: url}, "", ""), usedProviders, selection))
	require.NoError(t, usedProviders.TryLockSelection(ctx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"node@a": &routersession.SessionInfo{}, "node@b": &routersession.SessionInfo{}}, nil)
	return rp, calls, endRequest
}

// sendHookedReply hands the processor a provider's node error, as the direct dispatcher does.
func sendHookedReply(rp *RelayProcessor, provider string, delay time.Duration, status int, body string, flagged bool) {
	time.Sleep(delay)
	rp.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	rp.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
		Request:          &pairingtypes.RelayRequest{RelaySession: &pairingtypes.RelaySession{}, RelayData: &pairingtypes.RelayPrivateData{}},
		Reply:            &pairingtypes.RelayReply{Data: []byte(body)},
		ProviderInfo:     common.ProviderInfo{ProviderAddress: provider},
		StatusCode:       status,
		IsNodeError:      true,
		IsNotFoundAnswer: flagged,
	}})
}

// MAG-6332: the request's not-found answer hook hears of exactly the node errors the summary counts in
// NotFoundAnswers, read by the same verdict, so the faults held for a read's other providers are
// settled by the not-founds the read's policy acts on and by no other: on every interface, and never
// by a reply the processor reads as something else, such as a -32009 whose message names a
// connection fault, which the processor's prefix reads as no reply (common.ClassifyPrefix).
func TestNotFoundAnswerHook_HearsTheNotFoundsTheSummaryCounts(t *testing.T) {
	const (
		getRawTransaction  = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		sendRawTransaction = `{"jsonrpc":"1.0","id":"rf","method":"sendrawtransaction","params":["0200000001aa"]}`
		solanaLongTerm     = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"rf"}`
		solanaLongTermConn = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage: connection refused"},"id":"rf"}`
		solanaLedgerJump   = `{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"},"id":"rf"}`
		bitcoindTxNotFound = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"rf"}`
		internalError      = `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":"rf"}`
		// A REST read's not-found in the words of a chain's family rows: the Solana family's Tier-2 row
		// reads it on every transport, so a REST read on a Solana-family chain ends on a not-found row.
		restBlock         = "/cosmos/base/tendermint/v1beta1/blocks/17"
		restLongTerm      = `{"code":5,"message":"Slot 397535724 was skipped, or missing in long-term storage","details":[]}`
		restInternalError = `{"code":13,"message":"internal error","details":[]}`
	)
	type reply struct {
		status  int
		body    string
		flagged bool
	}
	for _, tc := range []struct {
		name          string
		rest          bool // a REST read of restBlock; else request on JSON-RPC
		chain         string
		request       string
		selection     Selection
		first, second reply
		want          int32
	}{
		{"Solana -32009, twice", false, "SOLANA", getRawTransaction, Stateless, reply{http.StatusOK, solanaLongTerm, false}, reply{http.StatusOK, solanaLongTerm, false}, 2},
		{"bitcoind's -5 inside a 500, then an internal error", false, "BTC", getRawTransaction, Stateless, reply{http.StatusInternalServerError, bitcoindTxNotFound, false}, reply{http.StatusOK, internalError, false}, 1},
		{"a not-found its sender flagged", false, "ETH1", getRawTransaction, Stateless, reply{http.StatusOK, internalError, true}, reply{http.StatusOK, internalError, false}, 1},
		{"a REST read's not-found row", true, "SOLANA", "", Stateless, reply{http.StatusNotFound, restLongTerm, false}, reply{http.StatusInternalServerError, restInternalError, false}, 1},

		{"a -32009 naming a connection fault is no reply", false, "SOLANA", getRawTransaction, Stateless, reply{http.StatusOK, solanaLongTermConn, false}, reply{http.StatusOK, solanaLongTermConn, false}, 0},
		{"Solana -32007 is pruned, not not-found", false, "SOLANA", getRawTransaction, Stateless, reply{http.StatusOK, solanaLedgerJump, false}, reply{http.StatusOK, solanaLedgerJump, false}, 0},
		{"a write's not-found", false, "SOLANA", sendRawTransaction, Stateful, reply{http.StatusOK, solanaLongTerm, false}, reply{http.StatusOK, solanaLongTerm, false}, 0},
		{"the same words on a REST read of a chain of another family", true, "COSMOSHUB", "", Stateless, reply{http.StatusNotFound, restLongTerm, false}, reply{http.StatusInternalServerError, restInternalError, false}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rp *RelayProcessor
			var calls *hookCalls
			if tc.rest {
				rp, calls, _ = newHookedProcessor(t, "COSMOSHUB", spectypes.APIInterfaceRest, tc.chain, restBlock, "", http.MethodGet, tc.selection)
			} else {
				rp, calls, _ = newHookedProcessor(t, "BTC", spectypes.APIInterfaceJsonRPC, tc.chain, "", tc.request, http.MethodPost, tc.selection)
			}
			go sendHookedReply(rp, "node@a", time.Millisecond, tc.first.status, tc.first.body, tc.first.flagged)
			go sendHookedReply(rp, "node@b", 2*time.Millisecond, tc.second.status, tc.second.body, tc.second.flagged)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(ctx)

			_, nodeErrors, _ := rp.GetResultsData()
			require.Len(t, nodeErrors, 2, "setup: both replies are node errors")
			require.Equal(t, int(tc.want), rp.GetResultsSummary().NotFoundAnswers, "the summary counts them")
			require.Equal(t, tc.want, calls.Load(), "the hook hears of each one the summary counts")
			require.ElementsMatch(t, []string{"node@a", "node@b"}[:tc.want], calls.providers(),
				"the hook is given the provider that gave each one")
		})
	}
}

// hookCalls records the providers a not-found answer hook is called with.
type hookCalls struct {
	mu    sync.Mutex
	heard []string
}

func (c *hookCalls) hear(provider string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.heard = append(c.heard, provider)
}

// Load is how many times the hook was called.
func (c *hookCalls) Load() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return int32(len(c.heard))
}

func (c *hookCalls) providers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.heard...)
}

// A not-found that reaches the processor once the request is over (ProcessRelaySend has returned and
// cancelled its context) is still stored and counted, through NodeResults, but settles nothing: the
// read has ended, and its held faults went with it.
func TestNotFoundAnswerHook_NotAfterTheRequestEnded(t *testing.T) {
	const (
		getRawTransaction = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		solanaLongTerm    = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"rf"}`
	)
	rp, calls, endRequest := newHookedProcessor(t, "BTC", spectypes.APIInterfaceJsonRPC, "SOLANA", "", getRawTransaction, http.MethodPost, Stateless)
	endRequest()
	sendHookedReply(rp, "node@a", 0, http.StatusOK, solanaLongTerm, false)

	require.Len(t, rp.NodeResults(), 1, "setup: the late reply is read")
	require.Equal(t, 1, rp.GetResultsSummary().NotFoundAnswers, "setup: and counted")
	require.Zero(t, calls.Load(), "the hook does not hear of it")
}

// A request whose context carries no hook is read as before.
func TestNotFoundAnswerHook_None(t *testing.T) {
	const (
		getRawTransaction = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		solanaLongTerm    = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"rf"}`
	)
	require.Nil(t, notFoundAnswerHookOf(context.Background()))
	rp := newBitcoinProcessor(t, "SOLANA", getRawTransaction, Stateless)
	go sendNodeReply(rp, "node@a", time.Millisecond, http.StatusOK, solanaLongTerm)
	go sendNodeReply(rp, "node@b", 2*time.Millisecond, http.StatusOK, solanaLongTerm)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = rp.WaitForResults(ctx)
	require.Equal(t, 2, rp.GetResultsSummary().NotFoundAnswers)
}

// The hook does not hear of a not-found to a request that itself carries the words of a row that
// reads a not-found: a node may quote the request in its own error, so the not-found may be the
// request's words and not the node's, and it settles no held strike (MAG-6332,
// common.RequestCarriesNotFoundWords). The same replies to a request without those words are heard.
func TestNotFoundAnswerHook_NotForARequestThatCarriesNotFoundWords(t *testing.T) {
	const (
		getRawTransaction  = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		solanaLongTerm     = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"rf"}`
		bitcoindTxNotFound = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"rf"}`
	)
	type heard struct {
		request string
		calls   int32
	}
	for _, tc := range []struct {
		name, chain, wordsRequest string
		status                    int
		reply                     string
	}{
		{"Solana's -32009 words", "SOLANA", `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["Slot 1 was skipped, or missing in long-term storage"]}`, http.StatusOK, solanaLongTerm},
		{"bitcoind's -5 not-found words", "BTC", `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["No such mempool or blockchain transaction"]}`, http.StatusInternalServerError, bitcoindTxNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, want := range []heard{{getRawTransaction, 2}, {tc.wordsRequest, 0}} {
				rp, calls, _ := newHookedProcessor(t, "BTC", spectypes.APIInterfaceJsonRPC, tc.chain, "", want.request, http.MethodPost, Stateless)
				go sendHookedReply(rp, "node@a", time.Millisecond, tc.status, tc.reply, false)
				go sendHookedReply(rp, "node@b", 2*time.Millisecond, tc.status, tc.reply, false)
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				_ = rp.WaitForResults(ctx)
				cancel()
				require.Equal(t, want.calls, calls.Load(), "the hook hears of the not-founds to %s", want.request)
			}
		})
	}
}

// MAG-5248 (956-8): a read batch's reply not of the batch's shape is the provider's fault whatever its
// elements say (common.RelayResult.UnpairedReply, rulebook R-O). One Solana -32009 answering a batch of
// two reads is no not-found answer: the summary counts none and the hook hears of none, so it neither
// ends the read nor settles a held strike, its own included. The batch's own reply of two -32009 is
// counted and heard.
func TestNotFoundAnswerHook_NotForABatchReplyNotOfTheBatchsShape(t *testing.T) {
	const (
		batch     = `[{"jsonrpc":"2.0","id":"a","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]},{"jsonrpc":"2.0","id":"b","method":"getblockcount","params":[]}]`
		longTermA = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"a"}`
		longTermB = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage"},"id":"b"}`
	)
	type reply struct {
		body     string
		unpaired error
	}
	theBatchs := reply{"[" + longTermA + "," + longTermB + "]", nil}
	notTheBatchs := reply{"[" + longTermA + "]", errors.New("not the batch's reply")}
	for _, tc := range []struct {
		name          string
		first, second reply
		want          int32
	}{
		{"the batch's reply, twice", theBatchs, theBatchs, 2},
		{"one not of the batch's shape, then the batch's", notTheBatchs, theBatchs, 1},
		{"not of the batch's shape, twice", notTheBatchs, notTheBatchs, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp, calls, _ := newHookedProcessor(t, "BTC", spectypes.APIInterfaceJsonRPC, "SOLANA", "", batch, http.MethodPost, Stateless)
			require.True(t, rp.RelayStateMachine.GetProtocolMessage().IsBatch(), "setup: a batch")
			send := func(provider string, delay time.Duration, r reply) {
				time.Sleep(delay)
				rp.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
				rp.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
					Request:       &pairingtypes.RelayRequest{RelaySession: &pairingtypes.RelaySession{}, RelayData: &pairingtypes.RelayPrivateData{}},
					Reply:         &pairingtypes.RelayReply{Data: []byte(r.body)},
					ProviderInfo:  common.ProviderInfo{ProviderAddress: provider},
					StatusCode:    http.StatusOK,
					IsNodeError:   true,
					UnpairedReply: r.unpaired,
				}})
			}
			go send("node@a", time.Millisecond, tc.first)
			go send("node@b", 2*time.Millisecond, tc.second)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(ctx)

			_, nodeErrors, _ := rp.GetResultsData()
			require.Len(t, nodeErrors, 2, "setup: both replies are node errors")
			require.Equal(t, int(tc.want), rp.GetResultsSummary().NotFoundAnswers, "the summary counts the batch's own not-founds only")
			require.Equal(t, tc.want, calls.Load(), "the hook hears of each one the summary counts")
		})
	}
}
