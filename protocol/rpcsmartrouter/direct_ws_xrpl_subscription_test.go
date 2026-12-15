package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

// An XRP Ledger node speaks rippled's WebSocket API, which a JSON-RPC subscribe does not fit: it
// reads a request's arguments from its own top level and ignores a nested params, so the router's
// subscribe subscribed the node to nothing and got back a result that names no subscription. The
// router could not read that result, so every XRPL subscribe failed, and each one was booked as a
// failure of the url. These tests run the router against a node that answers as rippled does.

// rippledNode answers the way rippled's WebSocket API does, as read from a live rippled 3.4.1:
//   - subscribe with top-level "streams" subscribes the socket to them. "ledger" is answered with
//     the current ledger, "transactions" with {}, and each pushes its frames every pushEvery;
//   - subscribe without them, such as one whose streams are nested in params, subscribes the
//     socket to nothing and is answered with {};
//   - an account named in rippledRefusals is refused with that error, and a stream other than
//     those two with malformedStream;
//   - unsubscribe takes the same top-level fields.
//
// Errors and pushes have rippled's shapes: an error is a name at the reply's top level, and a push
// carries no JSON-RPC members. Every push's ledger_hash names the socket it went out on.
type rippledNode struct {
	server    *httptest.Server
	upgrader  websocket.Upgrader
	pushEvery time.Duration

	mu       sync.Mutex
	requests []map[string]json.RawMessage
	pushes   map[string]bool // every push written, verbatim
	sockets  []*rippledSocket
}

type rippledSocket struct {
	index   int
	conn    *websocket.Conn
	writeMu sync.Mutex
	mu      sync.Mutex
	streams map[string]bool
}

// rippledRefusals are the errors rippled answers a subscribe with, by an account that stands for
// each in these tests. The router refuses a stream no XRP Ledger node publishes itself, so a
// refusal from the node is asked for by account.
var rippledRefusals = map[string]string{
	"rMalformed": `"error":"actMalformed","error_code":35,"error_message":"Account malformed."`,
	"rBusy":      `"error":"tooBusy","error_code":9,"error_message":"The server is too busy to help you now."`,
	"rBroken":    `"error":"internal","error_code":73,"error_message":"Internal error."`,
}

func newRippledNode(t *testing.T) *rippledNode {
	t.Helper()
	node := &rippledNode{pushEvery: 20 * time.Millisecond, pushes: map[string]bool{}}
	node.server = httptest.NewServer(http.HandlerFunc(node.serve))
	t.Cleanup(node.server.Close)
	return node
}

func (n *rippledNode) URL() string { return "ws" + strings.TrimPrefix(n.server.URL, "http") }

func (n *rippledNode) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := n.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	n.mu.Lock()
	sock := &rippledSocket{index: len(n.sockets), conn: conn, streams: map[string]bool{}}
	n.sockets = append(n.sockets, sock)
	n.mu.Unlock()
	defer conn.Close()

	done := make(chan struct{})
	defer close(done)
	go n.push(sock, done)

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var req map[string]json.RawMessage
		if err := json.Unmarshal(data, &req); err != nil {
			return
		}
		n.mu.Lock()
		n.requests = append(n.requests, req)
		n.mu.Unlock()
		n.answer(sock, req)
	}
}

func (n *rippledNode) answer(sock *rippledSocket, req map[string]json.RawMessage) {
	var method string
	_ = json.Unmarshal(req["command"], &method)
	id := string(req["id"])
	reply := func(result string) {
		sock.write(`{"id":` + id + `,"result":` + result + `,"status":"success","type":"response"}`)
	}
	var streams, accounts []string
	_ = json.Unmarshal(req["streams"], &streams)
	_ = json.Unmarshal(req["accounts"], &accounts)
	switch method {
	case "subscribe":
		for _, account := range accounts {
			if refusal, refused := rippledRefusals[account]; refused {
				sock.write(`{` + refusal + `,"id":` + id + `,"status":"error","type":"response"}`)
				return
			}
		}
		for _, stream := range streams {
			if stream != "ledger" && stream != "transactions" {
				sock.write(`{"error":"malformedStream","error_code":71,"error_message":"Stream malformed.","id":` + id + `,"status":"error","type":"response"}`)
				return
			}
		}
		sock.mu.Lock()
		for _, stream := range streams {
			sock.streams[stream] = true
		}
		sock.mu.Unlock()
		if len(streams) == 1 && streams[0] == "ledger" {
			reply(`{"fee_base":10,"ledger_hash":"E9D95C","ledger_index":86042,"ledger_time":849256183,"reserve_base":1000000,"reserve_inc":200000}`)
			return
		}
		reply(`{}`)
	case "unsubscribe":
		sock.mu.Lock()
		for _, stream := range streams {
			delete(sock.streams, stream)
		}
		sock.mu.Unlock()
		reply(`{}`)
	default:
		sock.write(`{"error":"unknownCmd","error_code":32,"error_message":"Unknown method.","id":` + id + `,"status":"error","type":"response"}`)
	}
}

func (n *rippledNode) push(sock *rippledSocket, done <-chan struct{}) {
	ticker := time.NewTicker(n.pushEvery)
	defer ticker.Stop()
	for ledger := 86043; ; ledger++ {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		sock.mu.Lock()
		streams := make([]string, 0, len(sock.streams))
		for stream := range sock.streams {
			streams = append(streams, stream)
		}
		sock.mu.Unlock()
		sort.Strings(streams)
		for _, stream := range streams {
			hash := fmt.Sprintf("S%dL%d", sock.index, ledger)
			frame := fmt.Sprintf(`{"fee_base":10,"ledger_hash":%q,"ledger_index":%d,"type":"ledgerClosed"}`, hash, ledger)
			if stream == "transactions" {
				frame = fmt.Sprintf(`{"engine_result":"tesSUCCESS","ledger_hash":%q,"ledger_index":%d,"transaction":{"TransactionType":"Payment"},"type":"transaction","validated":true}`, hash, ledger)
			}
			n.mu.Lock()
			n.pushes[frame] = true
			n.mu.Unlock()
			if sock.write(frame) != nil {
				return
			}
		}
	}
}

func (s *rippledSocket) write(frame string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.conn.WriteMessage(websocket.TextMessage, []byte(frame))
}

// requestsFor returns the requests the node read for method, in order.
func (n *rippledNode) requestsFor(method string) []map[string]json.RawMessage {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []map[string]json.RawMessage
	for _, req := range n.requests {
		var m string
		_ = json.Unmarshal(req["command"], &m)
		if m == method {
			out = append(out, req)
		}
	}
	return out
}

func (n *rippledNode) pushed(frame []byte) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.pushes[string(frame)]
}

func (n *rippledNode) socketCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.sockets)
}

// dropAll closes every socket, as a node restart does.
func (n *rippledNode) dropAll() {
	n.mu.Lock()
	sockets := append([]*rippledSocket(nil), n.sockets...)
	n.mu.Unlock()
	for _, sock := range sockets {
		_ = sock.conn.Close()
	}
}

// tallyOptimizer records the answers and failures booked on each url.
type tallyOptimizer struct {
	fakeSubscriptionOptimizer
	mu       sync.Mutex
	answered []string
	failed   []string
}

func (o *tallyOptimizer) AppendRelayData(url string, _ time.Duration, _, _ uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.answered = append(o.answered, url)
}

func (o *tallyOptimizer) AppendRelayFailure(url string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.failed = append(o.failed, url)
}

func (o *tallyOptimizer) tally() (answered, failed []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.answered...), append([]string(nil), o.failed...)
}

func newXRPLManager(t *testing.T, node *rippledNode, opt WebSocketEndpointOptimizer, config *WebsocketConfig) *DirectWSSubscriptionManager {
	t.Helper()
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "XRP", "jsonrpc",
		[]*common.NodeUrl{{Url: node.URL()}}, nil, opt, config)
	t.Cleanup(manager.Close)
	return manager
}

// xrplRequest is a client's JSON-RPC request on an XRP Ledger chain, in the collection that pairs
// subscribe with unsubscribe, as the XRP spec does.
func xrplRequest(t *testing.T, method string, id string, params interface{}) *mockWSProtocolMessageWithRawData {
	t.Helper()
	body, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": method, "params": params})
	require.NoError(t, err)
	return &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{
			method:          method,
			params:          params,
			parseDirectives: subscriptionDirectives([2]string{"subscribe", "unsubscribe"}),
		},
		rawData: body,
	}
}

func streamsParams(streams ...string) interface{} {
	list := make([]interface{}, len(streams))
	for i, stream := range streams {
		list[i] = stream
	}
	return []interface{}{map[string]interface{}{"streams": list}}
}

func subscribeXRPL(t *testing.T, manager *DirectWSSubscriptionManager, wsUID, id string, params interface{}) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	t.Helper()
	return subscribeXRPLFrom(t, manager, "10.0.0.1", wsUID, id, params)
}

// subscribeXRPLFrom is subscribeXRPL from the client at consumerIp: a client of its own, each
// with its own share of the per-client cap on XRP Ledger subscriptions.
func subscribeXRPLFrom(t *testing.T, manager *DirectWSSubscriptionManager, consumerIp, wsUID, id string, params interface{}) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return manager.StartSubscription(ctx, xrplRequest(t, "subscribe", id, params), "dapp", consumerIp, wsUID, nil)
}

func nextPushTo(t *testing.T, pushes <-chan *pairingtypes.RelayReply) []byte {
	t.Helper()
	select {
	case reply, ok := <-pushes:
		require.True(t, ok, "the subscription ended")
		return reply.Data
	case <-time.After(5 * time.Second):
		t.Fatal("no push reached the client")
		return nil
	}
}

func frameType(t *testing.T, frame []byte) string {
	t.Helper()
	var fields struct {
		Type string `json:"type"`
	}
	require.NoError(t, json.Unmarshal(frame, &fields))
	return fields.Type
}

func TestXRPLSubscription_IsServedAndNotBooked(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	opt := &tallyOptimizer{}
	manager := newXRPLManager(t, node, opt, nil)

	reply, pushes, err := subscribeXRPL(t, manager, "ws-1", `"client-1"`, streamsParams("ledger"))
	require.NoError(t, err)
	require.NotNil(t, pushes)

	// The client gets the node's result, under its own id: rippled names no subscription, so a
	// router id would name nothing the client can use.
	var first struct {
		ID     json.RawMessage        `json:"id"`
		Result map[string]interface{} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(reply.Data, &first))
	require.JSONEq(t, `"client-1"`, string(first.ID))
	require.EqualValues(t, 86042, first.Result["ledger_index"])

	// The node read a subscribe it understands: the streams at the top level, no params.
	subscribes := node.requestsFor("subscribe")
	require.Len(t, subscribes, 1)
	require.JSONEq(t, `["ledger"]`, string(subscribes[0]["streams"]))
	require.NotContains(t, subscribes[0], "params")

	// The stream reaches the client as the node sent it.
	for range 3 {
		push := nextPushTo(t, pushes)
		require.Equal(t, "ledgerClosed", frameType(t, push))
		require.True(t, node.pushed(push), "a push reaches the client as the node sent it: %s", push)
	}

	answered, failed := opt.tally()
	require.Empty(t, failed, "the node served the subscribe; nothing is booked against the url")
	require.Equal(t, []string{node.URL()}, answered, "a served subscribe is scored as an answer")
}

// A stream subscription follows the streams it opened with, and a subscribe to a stream it does not
// follow opens another, which follows that stream and the first one's (xrplStreamVersion). Each
// client is still handed only the frames of its own stream, and the router knows each upstream
// subscription by an id of its own.
func TestXRPLSubscription_AStreamTheOpenSubscriptionDoesNotFollowOpensAnother(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	manager := newXRPLManager(t, node, &tallyOptimizer{}, nil)

	_, ledgers, err := subscribeXRPL(t, manager, "ws-a", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	_, transactions, err := subscribeXRPL(t, manager, "ws-b", `1`, streamsParams("transactions"))
	require.NoError(t, err)

	require.Equal(t, 2, node.socketCount())
	for range 5 {
		require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, ledgers)))
		require.Equal(t, "transaction", frameType(t, nextPushTo(t, transactions)))
	}

	// The node names neither, so the router knows each by an id of its own.
	manager.lock.RLock()
	defer manager.lock.RUnlock()
	upstreamIDs := map[string]bool{}
	for _, sub := range manager.activeSubscriptions {
		require.NotEmpty(t, sub.upstreamID)
		upstreamIDs[sub.upstreamID] = true
	}
	require.Len(t, upstreamIDs, 2)
}

// rippled names a subscription by what it subscribes to, so a client unsubscribes with the params
// it subscribed with, and the node is told the same way.
func TestXRPLSubscription_IsJoinedAndUnsubscribedByItsParams(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	manager := newXRPLManager(t, node, &tallyOptimizer{}, nil)

	_, _, err := subscribeXRPL(t, manager, "ws-a", `"a-1"`, streamsParams("ledger"))
	require.NoError(t, err)
	joined, joinedPushes, err := subscribeXRPL(t, manager, "ws-b", `"b-1"`, streamsParams("ledger"))
	require.NoError(t, err)

	// The second client shares the subscription: the node is asked once, and the client gets the
	// node's result under its own id.
	require.Len(t, node.requestsFor("subscribe"), 1)
	var joinReply struct {
		ID     json.RawMessage        `json:"id"`
		Result map[string]interface{} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(joined.Data, &joinReply))
	require.JSONEq(t, `"b-1"`, string(joinReply.ID))
	require.EqualValues(t, 86042, joinReply.Result["ledger_index"])
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, joinedPushes)))

	unsubscribe := func(wsUID, id string, params interface{}) ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", id, params), "dapp", "10.0.0.1", wsUID, nil)
	}

	_, err = unsubscribe("ws-a", `"a-2"`, streamsParams("transactions"))
	require.ErrorIs(t, err, common.SubscriptionNotFoundError, "params that name none of the client's subscriptions")

	// The client leaving a subscription another still shares is answered as the node answers, and
	// the node is not told.
	resp, err := unsubscribe("ws-b", `"b-2"`, streamsParams("ledger"))
	require.NoError(t, err)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"b-2","result":{}}`, string(resp))
	require.Empty(t, node.requestsFor("unsubscribe"))

	// The last client out tells the node, with the streams at the top level, and gets its answer.
	resp, err = unsubscribe("ws-a", `"a-3"`, streamsParams("ledger"))
	require.NoError(t, err)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"a-3","result":{}}`, string(resp))
	unsubscribes := node.requestsFor("unsubscribe")
	require.Len(t, unsubscribes, 1)
	require.JSONEq(t, `["ledger"]`, string(unsubscribes[0]["streams"]))
	require.NotContains(t, unsubscribes[0], "params")
}

// A client that disconnects without unsubscribing leaves the router to tell the node.
func TestXRPLSubscription_TheLastClientGoneTellsTheNode(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	manager := newXRPLManager(t, node, &tallyOptimizer{}, nil)

	_, _, err := subscribeXRPL(t, manager, "ws-c", `1`, streamsParams("transactions"))
	require.NoError(t, err)
	require.NoError(t, manager.UnsubscribeAll(context.Background(), "dapp", "10.0.0.1", "ws-c", nil))

	require.Eventually(t, func() bool { return len(node.requestsFor("unsubscribe")) == 1 }, 5*time.Second, 10*time.Millisecond)
	unsubscribe := node.requestsFor("unsubscribe")[0]
	require.JSONEq(t, `["transactions"]`, string(unsubscribe["streams"]))
	require.NotContains(t, unsubscribe, "params")
}

// rippled refuses with an error name at the reply's top level. Read by its name, a refusal is
// booked only when it says the endpoint is at fault, and held off when it says the node is busy.
func TestXRPLSubscription_ANodesRefusalIsReadByItsName(t *testing.T) {
	for _, tc := range []struct {
		account string
		name    string
		scored  bool
		heldOff bool
	}{
		{account: "rMalformed", name: "actMalformed"},
		{account: "rBusy", name: "tooBusy", heldOff: true},
		{account: "rBroken", name: "internal", scored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := withFreshRelayHoldoff(t)
			node := newRippledNode(t)
			opt := &tallyOptimizer{}
			manager := newXRPLManager(t, node, opt, nil)

			_, _, err := subscribeXRPL(t, manager, "ws-1", `1`, accountParams(tc.account))
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.name)

			_, failed := opt.tally()
			if tc.scored {
				require.Equal(t, []string{node.URL()}, failed)
			} else {
				require.Empty(t, failed)
			}
			require.Equal(t, tc.heldOff, reg.HeldOff(node.URL(), node.URL()))
		})
	}
}

// An XRP Ledger subscription is named by one params object, which names a stream, an account or a
// book to follow. Anything else would subscribe the node to nothing, so the router refuses it
// without asking the node, or opening a connection to it, and books nothing. An object that names
// nothing took a connection of its own for a subscription to nothing, and ten of them filled the
// url's pool. A subscribe the node would refuse for its shape is refused the same way: each one
// cost the url a connection's handshake, dialed and closed for a refusal.
func TestXRPLSubscription_ParamsThatNameNothingAreNotSent(t *testing.T) {
	book := func(sides ...string) map[string]interface{} {
		entry := map[string]interface{}{}
		for _, side := range sides {
			entry[side] = map[string]interface{}{"currency": "XRP"}
		}
		return entry
	}
	for _, tc := range []struct {
		name   string
		params interface{}
	}{
		{name: "a stream name alone", params: []interface{}{"ledger"}},
		{name: "no params", params: nil},
		{name: "an object, not a list of one", params: map[string]interface{}{"streams": []interface{}{"ledger"}}},
		{name: "an object that names nothing to follow", params: []interface{}{map[string]interface{}{"n": 0}}},
		{name: "empty lists", params: []interface{}{map[string]interface{}{"streams": []interface{}{}, "accounts": []interface{}{}}}},
		{name: "a webhook url alone", params: []interface{}{map[string]interface{}{"url": "http://hook.example"}}},
		{name: "a stream no XRP Ledger node publishes", params: streamsParams("bogus")},
		{name: "a stream a node publishes to its administrators alone", params: streamsParams("peer_status")},
		{name: "a stream beside one that is", params: streamsParams("ledger", "bogus")},
		{name: "streams that are not a list", params: []interface{}{map[string]interface{}{"streams": "ledger"}}},
		{name: "an account that is not a string", params: []interface{}{map[string]interface{}{"accounts": []interface{}{7}}}},
		{name: "a book without its taker_gets", params: []interface{}{map[string]interface{}{"books": []interface{}{book("taker_pays")}}}},
		{name: "an api_version that is not a version", params: []interface{}{map[string]interface{}{"streams": []interface{}{"ledger"}, "api_version": "two"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			node := newRippledNode(t)
			opt := &tallyOptimizer{}
			manager := newXRPLManager(t, node, opt, nil)

			_, _, err := subscribeXRPL(t, manager, "ws-1", `1`, tc.params)
			require.ErrorIs(t, err, errSubscribeNotSent)
			require.ErrorAs(t, err, new(*chainlib.SubscriptionRefusedByRouter), "the client is told why")

			require.Zero(t, node.socketCount(), "no connection is opened for a subscribe that cannot be sent")
			require.Empty(t, node.requestsFor("subscribe"))
			_, failed := opt.tally()
			require.Empty(t, failed)
		})
	}
}

// An XRPL subscription no open one covers takes a connection of its own, so a url serves as many
// such subscriptions at once as its pool may open connections. Here the second asks for a stream the
// first does not follow. It is refused by the router itself, without asking the node, and is
// not booked; the refusal names no node. Nothing is held against the url: selection leaves it out
// while its pool stays full, and the url's relays and its chain tracker's poll go on.
func TestXRPLSubscription_EveryConnectionTakenRefusesWithoutBooking(t *testing.T) {
	registry := withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	opt := &tallyOptimizer{}
	config := DefaultWebsocketConfig()
	config.UpstreamPoolMaxConnections = 1
	manager := newXRPLManager(t, node, opt, config)

	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, streamsParams("transactions"))
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)
	require.NotContains(t, err.Error(), strings.TrimPrefix(node.URL(), "ws://"))

	require.Len(t, node.requestsFor("subscribe"), 1)
	_, failed := opt.tally()
	require.Empty(t, failed)
	require.False(t, registry.HeldOff(node.URL(), node.URL()), "the shared registry holds nothing against the url")
	require.False(t, manager.subscriptionHoldoffs().HeldOff(node.URL(), node.URL()), "nor does the manager's own")
}

// A node restart ends the socket; the router opens the subscription again the same way, on a new
// connection, and the client's stream goes on.
func TestXRPLSubscription_IsRestoredAfterTheNodeDropsIt(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newRippledNode(t)
	manager := newXRPLManager(t, node, &tallyOptimizer{}, nil)

	_, pushes, err := subscribeXRPL(t, manager, "ws-1", `1`, streamsParams("ledger"))
	require.NoError(t, err)
	require.Equal(t, "ledgerClosed", frameType(t, nextPushTo(t, pushes)))

	node.dropAll()

	require.Eventually(t, func() bool { return len(node.requestsFor("subscribe")) == 2 }, 10*time.Second, 10*time.Millisecond)
	restored := node.requestsFor("subscribe")[1]
	require.JSONEq(t, `["ledger"]`, string(restored["streams"]))
	require.NotContains(t, restored, "params")

	// A push from the new socket reaches the client.
	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("no push from the restored subscription reached the client")
		default:
		}
		push := nextPushTo(t, pushes)
		var fields struct {
			LedgerHash string `json:"ledger_hash"`
		}
		require.NoError(t, json.Unmarshal(push, &fields))
		if strings.HasPrefix(fields.LedgerHash, "S1") {
			return
		}
	}
}
