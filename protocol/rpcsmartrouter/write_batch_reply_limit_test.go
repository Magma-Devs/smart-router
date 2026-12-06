package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// countingUpstream answers 503 to every request and counts them.
func countingUpstream(t *testing.T, hits *atomic.Int64) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// batchOf is a batch of size requests: write first, then reads, each with an id of its own.
func batchOf(size int, write, read string) string {
	members := make([]string, 0, size)
	members = append(members, fmt.Sprintf(write, 0))
	for id := 1; id < size; id++ {
		members = append(members, fmt.Sprintf(read, id))
	}
	return "[" + strings.Join(members, ",") + "]"
}

// The router's own reply to a batch that holds a write and that no provider served answers each
// request under its id only up to the limit of the interface's node software at its default config, as
// long as --max-batch-request-size is not set: 1,000 on JSON-RPC (go-ethereum's
// --rpc.batch-request-limit), 10 on Tendermint RPC (CometBFT's max_request_batch_size). A larger
// batch gets one error object, id null, with the write's code, sentence, write_outcome and guid. Here
// the router refuses the batch before it asks any provider.
func TestWriteBatchReply_ABatchOverTheLimitGetsOneErrorObject(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, c := range []struct {
		name, chainID, apiInterface string
		write, read                 string
		limit                       int
	}{
		{
			"jsonrpc", "ETH1", spectypes.APIInterfaceJsonRPC,
			`{"jsonrpc":"2.0","id":%d,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`,
			`{"jsonrpc":"2.0","id":%d,"method":"eth_chainId","params":[]}`,
			1000,
		},
		{
			"tendermintrpc", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC,
			`{"jsonrpc":"2.0","id":%d,"method":"broadcast_tx_sync","params":{"tx":"dHg="}}`,
			`{"jsonrpc":"2.0","id":%d,"method":"status","params":{}}`,
			10,
		},
	} {
		send := func(t *testing.T, size int) (failedReplyClientRead, int64) {
			t.Helper()
			var hits atomic.Int64
			iface := writeIface(c.name+" batch", c.chainID, c.apiInterface, http.MethodPost, "/", batchOf(size, c.write, c.read))
			iface.headers = map[string]string{
				common.SELECT_PROVIDER_HEADER_NAME:           "upstream-1",
				common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1",
			}
			read := startFailedReplyRouter(t, iface, countingUpstream(t, &hits))()
			return read, hits.Load()
		}
		t.Run(c.name+": at the limit, each request under its id", func(t *testing.T) {
			read, hits := send(t, c.limit)
			require.Zero(t, hits, "the batch is refused before any provider is asked")
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply is an array: %.300s", read.body)
			require.Len(t, replies, c.limit)
			require.JSONEq(t, `0`, string(replies[0].ID))
			require.Equal(t, writeOutcomeNotSent, replies[0].Error.Data["write_outcome"], "the write's own object")
			require.JSONEq(t, fmt.Sprint(c.limit-1), string(replies[c.limit-1].ID))
			require.NotContains(t, replies[c.limit-1].Error.Data, "write_outcome", "a read's object says nothing about a transaction")
		})
		t.Run(c.name+": over the limit, one error object", func(t *testing.T) {
			read, hits := send(t, c.limit+1)
			require.Zero(t, hits, "the batch is refused before any provider is asked")
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			var reply routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &reply), "one error object, not a batch reply: %.300s", read.body)
			require.Equal(t, "2.0", reply.JSONRPC)
			require.JSONEq(t, `null`, string(reply.ID))
			require.Equal(t, writeOutcomeNotSent, reply.Error.Data["write_outcome"])
			require.Equal(t, read.guid, reply.Error.Data["guid"])
			require.NotEmpty(t, reply.Error.Data["router_error"])
			var code chainlib.RouterReplyCode
			for _, known := range chainlib.RouterReplyCodes {
				if known.Name == reply.Error.Data["router_error"] {
					code = known
				}
			}
			require.Equal(t, code.Code, reply.Error.Code, "the code router_error names")
			require.True(t, strings.HasSuffix(reply.Error.Message, "this transaction was not sent."), reply.Error.Message)
		})
	}
}

// A regression pin, which main passes too: through the router's real boot, a batch that holds a write
// and is pinned to a name the router does not have at all is refused by the listener, as a read is,
// with HTTP 400 and one error object, not a batch reply. A name the router has, here one that failed
// its boot check, is not the caller's mistake: the write's reply says it was not sent.
func TestWriteBatchReply_APinToANameTheRouterDoesNotHaveIsTheListenersRefusal(t *testing.T) {
	u := newFakeUpstreams(t)
	server := bootETH1Endpoint(t,
		[]*routersession.RPCStaticProviderEndpoint{
			{Name: "primary-1", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upPruned)}}},
			{Name: "wrong-chain-1", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, NodeUrls: []common.NodeUrl{{Url: u.httpURL("/wrong/" + upWrongChain)}}},
		},
		nil, nil)
	const batch = `[{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]},{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}]`
	send := func(t *testing.T, pin string) (*http.Response, []byte) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", bytes.NewBufferString(batch))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set(common.SELECT_PROVIDER_HEADER_NAME, pin)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		return response, body
	}

	t.Run("a name the router does not have", func(t *testing.T) {
		response, body := send(t, "no-such-provider")
		require.Equal(t, http.StatusBadRequest, response.StatusCode, "%s", body)
		var reply routerWriteReply
		require.NoError(t, json.Unmarshal(body, &reply), "one error object, not a batch reply: %s", body)
		require.Equal(t, routersession.SelectedProviderNotConfiguredError.Error(), reply.Error.Message)
		require.Equal(t, writeOutcomeNotSent, response.Header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	})
	t.Run("a name the router has", func(t *testing.T) {
		response, body := send(t, "wrong-chain-1")
		require.Equal(t, http.StatusOK, response.StatusCode, "%s", body)
		require.Equal(t, writeOutcomeNotSent, response.Header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		var replies []routerWriteReply
		require.NoError(t, json.Unmarshal(body, &replies), "a batch reply: %s", body)
		require.Len(t, replies, 2)
		require.Equal(t, chainlib.RouterReplyProviderUnavailable.Code, replies[0].Error.Code)
	})
}

// parseCountingParser counts the requests the router parses.
type parseCountingParser struct {
	chainlib.ChainParser
	parses atomic.Int64
}

func (p *parseCountingParser) ParseMsg(url string, data []byte, connectionType string, metadata []pairingtypes.Metadata, extensionInfo extensionslib.ExtensionInfo) (chainlib.ChainMessage, error) {
	p.parses.Add(1)
	return p.ChainParser.ParseMsg(url, data, connectionType, metadata, extensionInfo)
}

// Which requests of a batch are writes, and which add-on each needs, is read once, when the listener
// parses the batch: neither the router's reply to the batch nor the add-on refusal parses a request of
// it again.
func TestWriteBatchReply_NoRequestOfTheBatchIsParsedAgain(t *testing.T) {
	parser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	parser.SetSpec(ethWriteInTraceSpec(t))
	counting := &parseCountingParser{ChainParser: parser}
	rpcss := &RPCSmartRouterServer{chainParser: counting, listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}}

	for _, c := range []struct {
		name, body string
		refused    bool
	}{
		{"a write beside a request that needs an add-on", "[" + addOnRead + "," + baseWrite + "," + baseRead + "]", true},
		{"a write and a read that need no add-on", "[" + baseRead + "," + baseWrite + "," + baseRead + "]", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			protocolMessage, err := rpcss.ParseRelay(context.Background(), "", c.body, http.MethodPost, "", "", nil)
			require.NoError(t, err)
			counting.parses.Store(0)

			require.Equal(t, c.refused, rpcss.refusesWriteBatchForAddOn(protocolMessage))
			reply, _ := rpcss.writeOutcomeReply("7", protocolMessage, nil, writeVerdict{outcome: writeOutcomeNotSent}, nil, 0)
			require.Zero(t, counting.parses.Load(), "a request of the batch was parsed again")

			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal(reply.GetClientFacing().UpstreamBody, &replies))
			require.Len(t, replies, 3)
			for i, want := range []bool{false, true, false} {
				_, isWrite := replies[i].Error.Data["write_outcome"]
				require.Equal(t, want, isWrite, "request %d", i)
			}
		})
	}
}
