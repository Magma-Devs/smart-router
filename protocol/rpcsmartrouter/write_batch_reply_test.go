package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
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
	},
	{
		"tendermintrpc", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC,
		func(id string) string {
			return `{"jsonrpc":"2.0",` + idField(id) + `"method":"broadcast_tx_sync","params":{"tx":"dHg="}}`
		},
		func(id string) string { return `{"jsonrpc":"2.0",` + idField(id) + `"method":"status","params":{}}` },
	},
}

// evmRawTxHash0 is evmRawTx's hash, as the router computes it (evmRawTxHash).
var evmRawTxHash0 = hexutil.Encode(crypto.Keccak256(evmSignedTransaction(hexutil.MustDecode(evmRawTx))))

// writeHash is the hash the router computes for b's write: evmRawTx's on JSON-RPC, none on Tendermint
// RPC, whose broadcast_tx_sync has no formula. A split batch's write part of several writes gets each
// write's hash computed from the write alone (writeBatchSplit.writeHashes).
func (b batchInterface) writeHash() string {
	if b.apiInterface == spectypes.APIInterfaceJsonRPC {
		return evmRawTxHash0
	}
	return ""
}

// batchRequest is one request of a batch these tests send: a write or a read, and its id, a JSON
// value, or "" for none (a notification).
type batchRequest struct {
	write bool
	id    string
}

// batchOutcomeList is the Router-Write-Outcome a batch of requests carries when every write's verdict
// is outcome: one value per request in the batch's order, notifications included, "-" for a read, the
// first 100 and then see-log (Part I §2, R-O).
func batchOutcomeList(requests []batchRequest, outcome string) string {
	values := make([]string, 0, len(requests))
	for i, request := range requests {
		if i == chainlib.MaxBatchHeaderValues {
			values = append(values, "see-log")
			break
		}
		if request.write {
			values = append(values, outcome)
		} else {
			values = append(values, "-")
		}
	}
	return strings.Join(values, ", ")
}

// body is the batch of requests on b, in their order.
func (b batchInterface) body(requests []batchRequest) string {
	members := make([]string, 0, len(requests))
	for _, request := range requests {
		if request.write {
			members = append(members, b.write(request.id))
		} else {
			members = append(members, b.read(request.id))
		}
	}
	return "[" + strings.Join(members, ",") + "]"
}

// batchReplyObjects is the router's batch reply, an array, one raw object per entry.
func batchReplyObjects(t *testing.T, read failedReplyClientRead) []json.RawMessage {
	t.Helper()
	var objects []json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(read.body), &objects), "a batch reply is an array: %.400s", read.body)
	return objects
}

// requireCompactReadObject asserts a read's object in a batch reply on HTTP: under id, an error with
// code's code, message, and data with router_error alone.
func requireCompactReadObject(t *testing.T, object json.RawMessage, id string, code chainlib.RouterReplyCode, message string) {
	t.Helper()
	requireReadObject(t, object, id, code, message, map[string]string{"router_error": code.Name})
}

// requireReadObject asserts a read's object in a batch reply: under id, an error with code's code,
// message, and data, and nothing else.
func requireReadObject(t *testing.T, object json.RawMessage, id string, code chainlib.RouterReplyCode, message string, data map[string]string) {
	t.Helper()
	errorObject, err := json.Marshal(map[string]any{"code": code.Code, "message": message, "data": data})
	require.NoError(t, err)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":`+id+`,"error":`+string(errorObject)+`}`, string(object), "a read's object is compact")
}

// requireFullWriteObject asserts a write's object in a batch reply: under id, the write's full
// outcome reply, with code's code, message, and data naming the code, the outcome and the guid
// Router-Guid carries.
func requireFullWriteObject(t *testing.T, object json.RawMessage, id string, code chainlib.RouterReplyCode, message, outcome, guid string) {
	t.Helper()
	requireFullWriteObjectWithHash(t, object, id, code, message, outcome, guid, "")
}

// requireFullWriteObjectWithHash is requireFullWriteObject for a write whose hash the router computed,
// txHash, in data too; "" for none.
func requireFullWriteObjectWithHash(t *testing.T, object json.RawMessage, id string, code chainlib.RouterReplyCode, message, outcome, guid, txHash string) {
	t.Helper()
	require.NotEmpty(t, guid)
	var reply routerWriteReply
	require.NoError(t, json.Unmarshal(object, &reply), string(object))
	require.Equal(t, "2.0", reply.JSONRPC)
	require.JSONEq(t, id, string(reply.ID), "the write's own id")
	require.Equal(t, code.Code, reply.Error.Code, string(object))
	require.Equal(t, message, reply.Error.Message)
	data := map[string]string{"router_error": code.Name, "write_outcome": outcome, "guid": guid}
	if txHash != "" {
		data["tx_hash"] = txHash
	}
	require.Equal(t, data, reply.Error.Data, "a write's object is the full outcome reply")
}

// requireBatchReply asserts the router's own reply to a batch that holds a write: one object for each
// request with an id, under its id and in the batch's order, each write's object full and each
// read's compact.
func requireBatchReply(t *testing.T, read failedReplyClientRead, requests []batchRequest, write chainlib.RouterReplyCode, writeMessage, outcome, txHash string, readCode chainlib.RouterReplyCode, readMessage string) {
	t.Helper()
	objects := batchReplyObjects(t, read)
	answered := 0
	for _, request := range requests {
		if request.id == "" {
			continue
		}
		require.Greater(t, len(objects), answered, "request %s has no object: %.400s", request.id, read.body)
		if request.write {
			requireFullWriteObjectWithHash(t, objects[answered], request.id, write, writeMessage, outcome, read.guid, txHash)
		} else {
			requireCompactReadObject(t, objects[answered], request.id, readCode, readMessage)
		}
		answered++
	}
	require.Len(t, objects, answered, "one object for each request with an id, and none for a notification")
}

// requireBatchReplyReadsAnswered is requireBatchReply for a split batch whose reads were answered:
// each read's object is answer(id), the node's answer under the read's own id.
func requireBatchReplyReadsAnswered(t *testing.T, read failedReplyClientRead, requests []batchRequest, write chainlib.RouterReplyCode, writeMessage, outcome, txHash string, answer func(id string) string) {
	t.Helper()
	objects := batchReplyObjects(t, read)
	answered := 0
	for _, request := range requests {
		if request.id == "" {
			continue
		}
		require.Greater(t, len(objects), answered, "request %s has no object: %.400s", request.id, read.body)
		if request.write {
			requireFullWriteObjectWithHash(t, objects[answered], request.id, write, writeMessage, outcome, read.guid, txHash)
		} else {
			require.JSONEq(t, answer(request.id), string(objects[answered]))
		}
		answered++
	}
	require.Len(t, objects, answered, "one object for each request with an id, and none for a notification")
}

// pinnedAndBlocked sends iface pinned to upstream-1 and blocking it, so the router refuses the batch
// before it asks any provider. Selection refuses the pin as already failed
// (routersession.SelectedProviderAlreadyFailedError): the provider the request named cannot be
// asked, so each write and each read is PROVIDER_UNAVAILABLE (decision D16, MAG-5131).
func pinnedAndBlocked(iface failedReplyInterface) failedReplyInterface {
	iface.headers = map[string]string{
		common.SELECT_PROVIDER_HEADER_NAME:           "upstream-1",
		common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1",
	}
	return iface
}

// The router's own reply to a batch that holds a write and that no provider served answers every
// request that has an id, under its id, in the batch's order, however many requests the batch holds:
// each write with its full outcome reply, and each read with a compact error: its code, a short
// sentence, and router_error alone in data. Several writes each get their own full reply. A
// notification gets none.
// Here the router refuses the batch before it asks any provider, and in the second case every
// provider answers 429.
func TestWriteBatchReply_EveryWriteGetsItsFullReplyAndEveryReadACompactOne(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	several := []batchRequest{
		{id: `1`}, {write: true, id: `"w1"`}, {}, {id: `"r3"`}, {write: true}, {write: true, id: `"w2"`}, {id: `null`},
	}
	many := make([]batchRequest, 0, 25)
	for position := 0; position < 25; position++ {
		switch position {
		case 4, 17:
			many = append(many, batchRequest{write: true, id: fmt.Sprintf(`"w%d"`, position)})
		case 9:
			many = append(many, batchRequest{})
		default:
			many = append(many, batchRequest{id: fmt.Sprint(position + 1)})
		}
	}
	const throttle = `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limited"}}`
	for _, b := range batchInterfaces {
		for _, requests := range []struct {
			name  string
			batch []batchRequest
		}{{"several writes", several}, {"many requests", many}} {
			t.Run(b.name+": "+requests.name+": refused before any provider is asked", func(t *testing.T) {
				var hits atomic.Int64
				iface := pinnedAndBlocked(writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests.batch)))
				read := startFailedReplyRouter(t, iface, countingUpstream(t, &hits))()
				require.Zero(t, hits.Load(), "the batch is refused before any provider is asked")
				require.Equal(t, http.StatusOK, read.status, read.body)
				require.Equal(t, batchOutcomeList(requests.batch, writeOutcomeNotSent), read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
				// Each write carries its hash, computed from the write alone (R-O: every router element
				// carries tx_hash).
				requireBatchReply(t, read, requests.batch,
					chainlib.RouterReplyProviderUnavailable, "The selected provider cannot be asked - this transaction was not sent.", writeOutcomeNotSent, b.writeHash(),
					chainlib.RouterReplyProviderUnavailable, "The selected provider cannot be asked.")
			})
			t.Run(b.name+": "+requests.name+": every provider answered 429", func(t *testing.T) {
				iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests.batch))
				read := startFailedReplyRouter(t, iface,
					answeringUpstream(t, http.StatusTooManyRequests, throttle, "application/json"),
					answeringUpstream(t, http.StatusTooManyRequests, throttle, "application/json"))()
				require.Equal(t, http.StatusOK, read.status, read.body)
				require.Equal(t, batchOutcomeList(requests.batch, writeOutcomeUnknown), read.header.Get(common.WRITE_OUTCOME_HEADER_NAME),
					"one value per request in the batch's order, - for a read (Part I §2, R-O)")
				// The batch is split (MAG-5279): its reads go as a read batch, and each gets the node's
				// own answer to it under its own id.
				requireBatchReplyReadsAnswered(t, read, requests.batch,
					chainlib.RouterReplyOutcomeUnknown, unknownWriteMessage(b.writeHash()), writeOutcomeUnknown, b.writeHash(),
					func(id string) string {
						return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32005,"message":"rate limited"}}`
					})
			})
		}
	}
}

// A batch that holds a write and no request with an id gets no body, with the outcome header, on
// JSON-RPC and on Tendermint RPC.
func TestWriteBatchReply_ABatchWithNoIDGetsNoBody(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			var hits atomic.Int64
			requests := []batchRequest{{}, {write: true}, {}, {write: true}}
			body := b.body(requests)
			read := startFailedReplyRouter(t, pinnedAndBlocked(writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", body)), countingUpstream(t, &hits))()
			require.Zero(t, hits.Load())
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, batchOutcomeList(requests, writeOutcomeNotSent), read.header.Get(common.WRITE_OUTCOME_HEADER_NAME),
				"one value per request, notifications included (Part I R-O)")
			require.Empty(t, read.body, "a batch with no request that has an id gets no body")
		})
	}
}

// The body alone triggers the add-on refusal: a batch that holds a write and a request that needs an
// add-on no write in it needs is refused before any provider is asked. The refusal is Part I R-C's
// for a refused batch (Avi's ruling of 12-09 on ticket 5953): HTTP 400, one REQUEST_REFUSED object
// under id null with write_outcome not_sent, and Router-Write-Outcome with one value per request of
// the batch, the notification included: not_sent for the write, - for each read.
func TestWriteBatchReply_TheAddOnRefusalIsOneObjectUnderIDNull(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	relayEnds := captureRelayEnds(t)
	const traceGet = `"method":"trace_get","params":["0x5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6",["0x0"]]}`
	body := `[` +
		`{"jsonrpc":"2.0","id":1,` + traceGet + `,` +
		`{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]},` +
		`{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]},` +
		`{"jsonrpc":"2.0","method":"eth_chainId","params":[]},` +
		`{"jsonrpc":"2.0","id":"t",` + traceGet + `,` +
		`{"jsonrpc":"2.0","id":"b","method":"eth_blockNumber","params":[]}]`
	var hits atomic.Int64
	iface := writeIface("jsonrpc batch", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", body)
	read := startFailedReplyRouter(t, iface, countingUpstream(t, &hits), countingUpstream(t, &hits))()
	time.Sleep(100 * time.Millisecond)
	require.Zero(t, hits.Load(), "nothing is sent")
	requireRefusedWriteBatch(t, read, "-, -, not_sent, -, -, -")
	guid, err := strconv.ParseUint(read.guid, 10, 64)
	require.NoError(t, err)
	event := relayEndOfGUID(t, relayEnds, guid)
	require.EqualValues(t, http.StatusBadRequest, event["status"], "relay_end records the status the client got")
	require.Equal(t, relayOutcomeRejectedBeforeDispatch, event["outcome"])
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
		require.Equal(t, routersession.SelectedProviderNotConfiguredError.Error()+".", reply.Error.Message)
		require.Equal(t, writeOutcomeNotSent+", -", response.Header.Get(common.WRITE_OUTCOME_HEADER_NAME),
			"not_sent for each write, - for the read (Part I R-C, the refused batch that holds a write)")
		require.Equal(t, "eth_sendRawTransaction&eth_chainId", response.Header.Get(common.USER_REQUEST_TYPE), "the client's whole batch")
	})
	t.Run("a name the router has", func(t *testing.T) {
		response, body := send(t, "wrong-chain-1")
		require.Equal(t, http.StatusOK, response.StatusCode, "%s", body)
		require.Equal(t, writeOutcomeNotSent+", -", response.Header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		var replies []routerWriteReply
		require.NoError(t, json.Unmarshal(body, &replies), "a batch reply: %s", body)
		require.Len(t, replies, 2)
		require.Equal(t, chainlib.RouterReplyProviderUnavailable.Code, replies[0].Error.Code)
		objects := batchReplyObjects(t, failedReplyClientRead{body: string(body)})
		requireCompactReadObject(t, objects[1], `1`, chainlib.RouterReplyProviderUnavailable, "The selected provider cannot be asked.")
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
			if c.refused {
				refusal := refusedWriteBatchReply(utils.WithUniqueIdentifier(context.Background(), 7), protocolMessage)
				require.Zero(t, counting.parses.Load(), "the refusal parsed a request of the batch again")
				require.Equal(t, "-, not_sent, -", writeOutcomeHeader(t, refusal))
			}
			reply, _ := rpcss.writeOutcomeReply(utils.WithUniqueIdentifier(context.Background(), 7), protocolMessage, nil, writeVerdict{outcome: writeOutcomeNotSent}, nil, 0)
			require.Zero(t, counting.parses.Load(), "a request of the batch was parsed again")

			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal(reply.GetClientFacing().UpstreamBody, &replies))
			require.Len(t, replies, 3)
			for i, isWrite := range []bool{false, true, false} {
				if isWrite {
					require.Equal(t, writeOutcomeNotSent, replies[i].Error.Data["write_outcome"], "request %d", i)
					require.Equal(t, "7", replies[i].Error.Data["guid"], "request %d", i)
					continue
				}
				require.Equal(t, map[string]string{"router_error": replies[i].Error.Data["router_error"]}, replies[i].Error.Data, "request %d: a read's data holds router_error alone", i)
				require.NotEmpty(t, replies[i].Error.Data["router_error"], "request %d", i)
			}
		})
	}
}

// A WebSocket frame has no headers, so on a WebSocket each read's object in the router's reply to a
// batch that holds a write carries the frame's guid beside router_error: the guid each write's object
// carries. Here every provider answers 503 with no body.
func TestWriteBatchReply_OnAWebSocketEachReadCarriesTheGUID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	requests := []batchRequest{{id: `1`}, {write: true, id: `"w1"`}, {}, {write: true, id: `"w2"`}, {id: `"r"`}}
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests))
			// No upstream answers in JSON-RPC, so the reads, which go as a read batch of their own
			// (MAG-5279), get the router's compact object, and the writes may have run.
			_, address, _ := startFailedReplyListener(t, iface,
				answeringUpstream(t, http.StatusServiceUnavailable, "", ""),
				answeringUpstream(t, http.StatusServiceUnavailable, "", ""))
			client, _, err := websocket.DefaultDialer.Dial("ws://"+address+"/ws", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })
			require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(iface.body)))
			_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
			_, frame, err := client.ReadMessage()
			require.NoError(t, err, "the batch is answered")

			var objects []json.RawMessage
			require.NoError(t, json.Unmarshal(frame, &objects), "a batch reply is an array: %s", frame)
			require.Len(t, objects, 4, "every request with an id: %s", frame)
			var write routerWriteReply
			require.NoError(t, json.Unmarshal(objects[1], &write))
			guid := write.Error.Data["guid"]
			require.NotEmpty(t, guid, "a write's object carries the frame's guid")
			requireFullWriteObjectWithHash(t, objects[1], `"w1"`, chainlib.RouterReplyOutcomeUnknown, unknownWriteMessage(b.writeHash()), writeOutcomeUnknown, guid, b.writeHash())
			requireFullWriteObjectWithHash(t, objects[2], `"w2"`, chainlib.RouterReplyOutcomeUnknown, unknownWriteMessage(b.writeHash()), writeOutcomeUnknown, guid, b.writeHash())
			readData := map[string]string{"router_error": chainlib.RouterReplyNoProviderAnswer.Name, "guid": guid}
			requireReadObject(t, objects[0], `1`, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request.", readData)
			requireReadObject(t, objects[3], `"r"`, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request.", readData)
		})
	}
}

// unrecordedChainMessage is a parsed request whose parse record the reply cannot reach, as for a
// message the parser did not build.
type unrecordedChainMessage struct{ chainlib.ChainMessage }

// A batch the parser recorded nothing for is answered the safe way: every request with an id gets the
// write's full reply, a read too, which tells the client to look the transaction up rather than that
// nothing happened. A batch with no request data to read ids from gets the write's reply once.
func TestWriteOutcomeReply_ABatchWithNoRecordIsAnsweredAsWrites(t *testing.T) {
	parser := relayEndSpecParser(t, "ETH1", spectypes.APIInterfaceJsonRPC)
	rpcss := &RPCSmartRouterServer{chainParser: parser, listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}}
	body := `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},` +
		`{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]},` +
		`{"jsonrpc":"2.0","method":"eth_chainId","params":[]}]`
	parsed, err := parser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	_, recorded := chainlib.BatchElements(parsed)
	require.True(t, recorded, "the parser records the batch")
	ctx := utils.WithUniqueIdentifier(context.Background(), 7)
	unknown := writeVerdict{outcome: writeOutcomeUnknown}
	const fullWrite = `{"code":-32096,"message":"Status unknown - this transaction may have been broadcast. Look up this transaction by the hash of your signed bytes before signing anything new.","data":{"router_error":"OUTCOME_UNKNOWN","write_outcome":"unknown","guid":"7"}}`

	t.Run("no record: each request with an id gets the write's reply", func(t *testing.T) {
		protocolMessage := chainlib.NewProtocolMessage(unrecordedChainMessage{parsed}, nil, &pairingtypes.RelayPrivateData{Data: []byte(body), ConnectionType: http.MethodPost}, "", "")
		require.True(t, protocolMessage.IsBatch())
		_, recorded := chainlib.BatchElements(protocolMessage)
		require.False(t, recorded)
		reply, _ := rpcss.writeOutcomeReply(ctx, protocolMessage, nil, unknown, nil, 1)
		require.JSONEq(t, `[{"jsonrpc":"2.0","id":1,"error":`+fullWrite+`},{"jsonrpc":"2.0","id":"w","error":`+fullWrite+`}]`,
			string(reply.GetClientFacing().UpstreamBody))
	})
	t.Run("no record and no request data: the write's reply once", func(t *testing.T) {
		protocolMessage := chainlib.NewProtocolMessage(unrecordedChainMessage{parsed}, nil, nil, "", "")
		reply, _ := rpcss.writeOutcomeReply(ctx, protocolMessage, nil, unknown, nil, 1)
		var object struct {
			Error json.RawMessage `json:"error"`
		}
		require.NoError(t, json.Unmarshal(reply.GetClientFacing().UpstreamBody, &object), "one object: %s", reply.GetClientFacing().UpstreamBody)
		require.JSONEq(t, fullWrite, string(object.Error))
	})
}
