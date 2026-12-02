package relaycore

import (
	"context"
	"net/http"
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

// chainGetter names the chain a processor serves.
type chainGetter string

func (chainID chainGetter) GetChainIdAndApiInterface() (string, string) {
	return string(chainID), spectypes.APIInterfaceJsonRPC
}

// newBitcoinProcessor builds a processor for one BTC JSON-RPC request asked of two providers, with
// the chain its getter names.
func newBitcoinProcessor(t *testing.T, chainID chainGetter, request string, selection Selection) *RelayProcessor {
	t.Helper()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "BTC", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("", []byte(request), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	usedProviders := routersession.NewUsedProviders(nil)
	rp := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, chainID,
		newMockRelayStateMachineWithSelection(chainlib.NewProtocolMessage(chainMsg, nil, nil, "", ""), usedProviders, selection))
	require.NoError(t, usedProviders.TryLockSelection(ctx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"node@a": &routersession.SessionInfo{}, "node@b": &routersession.SessionInfo{}}, nil)
	return rp
}

// sendNodeReply hands the processor a provider's reply, as the direct dispatcher does: the status
// and body the node answered with, a not-found inside a 500 included.
func sendNodeReply(rp *RelayProcessor, provider string, delay time.Duration, status int, body string) {
	time.Sleep(delay)
	rp.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	rp.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
		Request:      &pairingtypes.RelayRequest{RelaySession: &pairingtypes.RelaySession{}, RelayData: &pairingtypes.RelayPrivateData{}},
		Reply:        &pairingtypes.RelayReply{Data: []byte(body)},
		ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
		StatusCode:   status,
		IsNodeError:  true,
	}})
}

// MAG-4448: the summary counts the not-founds the not-found rule treats as the answer, bitcoind's -5
// transaction and block not-found on a single stateless read, and nothing else.
func TestResultsSummary_NotFoundAnswers(t *testing.T) {
	const (
		getRawTransaction  = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		sendRawTransaction = `{"jsonrpc":"1.0","id":"rf","method":"sendrawtransaction","params":["0200000001aa"]}`
		txNotFound         = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"rf"}`
		blockNotFound      = `{"jsonrpc":"2.0","error":{"code":-5,"message":"Block not found"},"id":"rf"}`
		heightOutOfRange   = `{"result":null,"error":{"code":-8,"message":"Block height out of range"},"id":"rf"}`
		noTxIndex          = `{"result":null,"error":{"code":-5,"message":"No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions."},"id":"rf"}`
	)
	for _, tc := range []struct {
		name      string
		chain     chainGetter
		request   string
		selection Selection
		first     string
		second    string
		want      int
	}{
		{"a not-found inside a 500 and one inside a 200", "BTC", getRawTransaction, Stateless, txNotFound, blockNotFound, 2},
		{"the behind row and the missing index are not", "BTC", getRawTransaction, Stateless, heightOutOfRange, noTxIndex, 0},
		{"another chain's not-found is not", "ETH1", getRawTransaction, Stateless, txNotFound, blockNotFound, 0},
		{"a write's is not", "BTC", sendRawTransaction, Stateful, txNotFound, blockNotFound, 0},
		// The guard the selection check does not cover: a write is not a single read, whatever its
		// selection.
		{"a write's is not, whatever its selection", "BTC", sendRawTransaction, Stateless, txNotFound, blockNotFound, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := newBitcoinProcessor(t, tc.chain, tc.request, tc.selection)
			go sendNodeReply(rp, "node@a", time.Millisecond, http.StatusInternalServerError, tc.first)
			go sendNodeReply(rp, "node@b", 2*time.Millisecond, http.StatusOK, tc.second)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(ctx)

			_, nodeErrors, _ := rp.GetResultsData()
			require.Len(t, nodeErrors, 2, "setup: both replies are node errors")
			require.Equal(t, tc.want, rp.GetResultsSummary().NotFoundAnswers)
		})
	}
}
