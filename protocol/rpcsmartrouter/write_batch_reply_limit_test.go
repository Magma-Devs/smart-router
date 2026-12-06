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

// batchInterface is one interface's batch members for these tests: a write and a read, each built
// with an id or none (idField).
type batchInterface struct {
	name, chainID, apiInterface string
	write, read                 func(id string) string
	limit                       int
}

// idField is a request's id member for id, a JSON value, or none for "" (a notification).
func idField(id string) string {
	if id == "" {
		return ""
	}
	return `"id":` + id + `,`
}

var batchInterfaces = []batchInterface{
	{
		"jsonrpc", "ETH1", spectypes.APIInterfaceJsonRPC,
		func(id string) string {
			return `{"jsonrpc":"2.0",` + idField(id) + `"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
		},
		func(id string) string {
			return `{"jsonrpc":"2.0",` + idField(id) + `"method":"eth_chainId","params":[]}`
		},
		1000,
	},
	{
		"tendermintrpc", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC,
		func(id string) string {
			return `{"jsonrpc":"2.0",` + idField(id) + `"method":"broadcast_tx_sync","params":{"tx":"dHg="}}`
		},
		func(id string) string { return `{"jsonrpc":"2.0",` + idField(id) + `"method":"status","params":{}}` },
		10,
	},
}

// batchOf is a batch of size requests, reads with ids 1, 2, … (or none, when withIDs is false), with
// writes[i] at position i of writesAt: each write's id, "" for none.
func (b batchInterface) batchOf(size int, withIDs bool, writesAt map[int]string) string {
	members := make([]string, 0, size)
	for position := 0; position < size; position++ {
		if id, isWrite := writesAt[position]; isWrite {
			members = append(members, b.write(id))
			continue
		}
		id := ""
		if withIDs {
			id = fmt.Sprint(position + 1)
		}
		members = append(members, b.read(id))
	}
	return "[" + strings.Join(members, ",") + "]"
}

// requireRouterCode asserts that reply's code is the one its router_error names.
func requireRouterCode(t *testing.T, reply routerWriteReply) {
	t.Helper()
	require.NotEmpty(t, reply.Error.Data["router_error"])
	for _, known := range chainlib.RouterReplyCodes {
		if known.Name == reply.Error.Data["router_error"] {
			require.Equal(t, known.Code, reply.Error.Code, "the code router_error names")
			return
		}
	}
	require.Fail(t, "no such router code", reply.Error.Data["router_error"])
}

// The router's own reply to a batch that holds a write and that no provider served answers each
// request under its id only up to the limit of the interface's node software at its default config,
// as long as --max-batch-request-size is not set: 1,000 on JSON-RPC (go-ethereum's
// --rpc.batch-request-limit), 10 on Tendermint RPC (CometBFT's max_request_batch_size). A larger batch
// gets an array of one object, as go-ethereum answers a batch over its own limit: the write's reply
// under the id of the first write that has one, or, when no write has an id, the reply of the first
// request that has one, under its id. A batch with no request that has an id gets no body at any size.
// Router-Write-Outcome speaks for the whole batch. Here the router refuses the batch before it asks
// any provider.
func TestWriteBatchReply_ABatchOverTheLimitGetsOneObjectUnderTheWritesID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, b := range batchInterfaces {
		send := func(t *testing.T, body string) failedReplyClientRead {
			t.Helper()
			var hits atomic.Int64
			iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", body)
			iface.headers = map[string]string{
				common.SELECT_PROVIDER_HEADER_NAME:           "upstream-1",
				common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1",
			}
			read := startFailedReplyRouter(t, iface, countingUpstream(t, &hits))()
			require.Zero(t, hits.Load(), "the batch is refused before any provider is asked")
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			return read
		}
		oneReply := func(t *testing.T, read failedReplyClientRead) routerWriteReply {
			t.Helper()
			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "an array: %.300s", read.body)
			require.Len(t, replies, 1, "%.300s", read.body)
			require.Equal(t, "2.0", replies[0].JSONRPC)
			require.Equal(t, read.guid, replies[0].Error.Data["guid"])
			requireRouterCode(t, replies[0])
			return replies[0]
		}
		requireWritesReply := func(t *testing.T, reply routerWriteReply, id string) {
			t.Helper()
			require.JSONEq(t, id, string(reply.ID), "the write's own id")
			require.Equal(t, writeOutcomeNotSent, reply.Error.Data["write_outcome"])
			require.True(t, strings.HasSuffix(reply.Error.Message, "this transaction was not sent."), reply.Error.Message)
		}

		t.Run(b.name+": at the limit, each request under its id", func(t *testing.T) {
			read := send(t, b.batchOf(b.limit, true, map[int]string{0: `"w"`}))
			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply is an array: %.300s", read.body)
			require.Len(t, replies, b.limit)
			requireWritesReply(t, replies[0], `"w"`)
			require.JSONEq(t, fmt.Sprint(b.limit), string(replies[b.limit-1].ID))
			require.NotContains(t, replies[b.limit-1].Error.Data, "write_outcome", "a read's object says nothing about a transaction")
		})
		t.Run(b.name+": over the limit, the write's reply under its id", func(t *testing.T) {
			read := send(t, b.batchOf(b.limit+1, true, map[int]string{3: `"w"`}))
			requireWritesReply(t, oneReply(t, read), `"w"`)
		})
		t.Run(b.name+": over the limit with two writes, under the first write's id", func(t *testing.T) {
			read := send(t, b.batchOf(b.limit+1, true, map[int]string{2: `"w1"`, 5: `"w2"`}))
			requireWritesReply(t, oneReply(t, read), `"w1"`)
		})
		t.Run(b.name+": over the limit with a write that has no id, the first request's reply under its id", func(t *testing.T) {
			read := send(t, b.batchOf(b.limit+1, true, map[int]string{0: ""}))
			reply := oneReply(t, read)
			require.JSONEq(t, `2`, string(reply.ID), "the first request that has an id")
			require.NotContains(t, reply.Error.Data, "write_outcome", "a read's object says nothing about a transaction")
			require.NotContains(t, reply.Error.Message, "transaction")
		})
		for _, size := range []int{b.limit, b.limit + 1} {
			t.Run(fmt.Sprintf("%s: %d notifications, no body", b.name, size), func(t *testing.T) {
				read := send(t, b.batchOf(size, false, map[int]string{0: ""}))
				require.Empty(t, read.body, "a batch with no request that has an id gets no body")
			})
		}
	}
}

// A batch that holds a write, sent to every provider, whose every copy came back with a 429 is unknown,
// and over the limit its reply is still the write's: OUTCOME_UNKNOWN under the write's id.
func TestWriteBatchReply_AnUnknownWriteOverTheLimitIsAnsweredUnderItsID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const throttle = `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limited"}}`
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.batchOf(b.limit+1, true, map[int]string{4: `"w"`}))
			read := startFailedReplyRouter(t, iface,
				answeringUpstream(t, http.StatusTooManyRequests, throttle, "application/json"),
				answeringUpstream(t, http.StatusTooManyRequests, throttle, "application/json"))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "an array: %.300s", read.body)
			require.Len(t, replies, 1, "%.300s", read.body)
			require.JSONEq(t, `"w"`, string(replies[0].ID), "the write's own id")
			require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, replies[0].Error.Code)
			require.Equal(t, unknownWriteMessage(""), replies[0].Error.Message)
			require.Equal(t, writeOutcomeUnknown, replies[0].Error.Data["write_outcome"])
			require.Equal(t, read.guid, replies[0].Error.Data["guid"])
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
