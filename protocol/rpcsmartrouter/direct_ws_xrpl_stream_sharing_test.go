package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// streamsRippled answers as rippled's WebSocket API does for every stream a client may follow.
// Each socket follows the streams it was subscribed to, and every tick pushes, for each, the frame
// rippled sends for it, naming the tick and the socket. As rippled's pubValidatedTransaction does, a
// validated transaction goes once to a socket for each transaction stream it follows, so a socket
// that follows both gets it twice, and a socket that follows the proposed stream also gets a
// transaction that is not validated yet. A subscribe is answered with the ledger stream's fields
// when it names the ledger stream, and the server stream's when it names that.
type streamsRippled struct {
	server   *httptest.Server
	upgrader websocket.Upgrader

	mu           sync.Mutex
	tick         int
	sockets      []*streamsSocket
	subscribes   [][]string
	unsubscribes [][]string
	done         chan struct{}
}

type streamsSocket struct {
	index   int
	conn    *websocket.Conn
	writeMu sync.Mutex
	mu      sync.Mutex
	follows map[string]bool
	closed  bool
}

var streamsRippledStreams = map[string]bool{
	"book_changes": true, "consensus": true, "ledger": true, "manifests": true, "server": true,
	"transactions": true, "transactions_proposed": true, "validations": true,
}

func newStreamsRippled(t *testing.T) *streamsRippled {
	t.Helper()
	node := &streamsRippled{done: make(chan struct{})}
	node.server = httptest.NewServer(http.HandlerFunc(node.serve))
	go node.run()
	t.Cleanup(func() { close(node.done); node.server.Close() })
	return node
}

func (n *streamsRippled) URL() string { return "ws" + strings.TrimPrefix(n.server.URL, "http") }

func (n *streamsRippled) socketCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.sockets)
}

func (n *streamsRippled) subscribeRequests() [][]string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([][]string(nil), n.subscribes...)
}

func (n *streamsRippled) unsubscribeRequests() [][]string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([][]string(nil), n.unsubscribes...)
}

// dropAll closes every socket, as a node restart does.
func (n *streamsRippled) dropAll() {
	n.mu.Lock()
	sockets := append([]*streamsSocket(nil), n.sockets...)
	n.mu.Unlock()
	for _, sock := range sockets {
		_ = sock.conn.Close()
	}
}

func (n *streamsRippled) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := n.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	n.mu.Lock()
	sock := &streamsSocket{index: len(n.sockets), conn: conn, follows: map[string]bool{}}
	n.sockets = append(n.sockets, sock)
	n.mu.Unlock()
	defer func() {
		sock.mu.Lock()
		sock.closed = true
		sock.mu.Unlock()
		conn.Close()
	}()
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var req map[string]json.RawMessage
		if json.Unmarshal(data, &req) != nil {
			return
		}
		n.answer(sock, req)
	}
}

func (n *streamsRippled) answer(sock *streamsSocket, req map[string]json.RawMessage) {
	var method string
	_ = json.Unmarshal(req["command"], &method)
	id := string(req["id"])
	var streams []string
	_ = json.Unmarshal(req["streams"], &streams)
	for _, stream := range streams {
		if !streamsRippledStreams[stream] {
			_ = sock.write(`{"error":"malformedStream","error_code":71,"error_message":"Stream malformed.","id":` + id + `,"status":"error","type":"response"}`)
			return
		}
	}
	switch method {
	case "subscribe":
		n.mu.Lock()
		n.subscribes = append(n.subscribes, streams)
		tick := n.tick
		n.mu.Unlock()
		sock.mu.Lock()
		result := map[string]interface{}{}
		for _, stream := range streams {
			sock.follows[stream] = true
			switch stream {
			case "ledger":
				result["ledger_index"] = 1000 + tick
				result["ledger_hash"] = fmt.Sprintf("H%d", tick)
				result["fee_base"] = 10
			case "server":
				result["server_status"] = "full"
				result["load_factor"] = 256
			}
		}
		sock.mu.Unlock()
		encoded, _ := json.Marshal(result)
		_ = sock.write(`{"id":` + id + `,"result":` + string(encoded) + `,"status":"success","type":"response"}`)
	case "unsubscribe":
		n.mu.Lock()
		n.unsubscribes = append(n.unsubscribes, streams)
		n.mu.Unlock()
		sock.mu.Lock()
		for _, stream := range streams {
			delete(sock.follows, stream)
		}
		sock.mu.Unlock()
		_ = sock.write(`{"id":` + id + `,"result":{},"status":"success","type":"response"}`)
	default:
		_ = sock.write(`{"error":"unknownCmd","error_code":32,"error_message":"Unknown method.","id":` + id + `,"status":"error","type":"response"}`)
	}
}

func (n *streamsRippled) run() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.done:
			return
		case <-ticker.C:
		}
		n.mu.Lock()
		n.tick++
		tick := n.tick
		sockets := append([]*streamsSocket(nil), n.sockets...)
		n.mu.Unlock()
		for _, sock := range sockets {
			sock.mu.Lock()
			follows := make(map[string]bool, len(sock.follows))
			for stream := range sock.follows {
				follows[stream] = true
			}
			closed := sock.closed
			sock.mu.Unlock()
			if closed {
				continue
			}
			for _, frame := range streamsFrames(follows, tick, sock.index) {
				_ = sock.write(frame)
			}
		}
	}
}

// streamsFrames are the frames a socket following the streams in follows gets at tick, in rippled's
// order.
func streamsFrames(follows map[string]bool, tick, socket int) []string {
	var frames []string
	add := func(frame string) {
		frames = append(frames, fmt.Sprintf(`{%s,"seq":%d,"socket":%d}`, frame, tick, socket))
	}
	if follows["ledger"] {
		add(`"type":"ledgerClosed","ledger_index":` + fmt.Sprint(1000+tick))
	}
	if follows["book_changes"] {
		add(`"type":"bookChanges","changes":[]`)
	}
	validated := `"type":"transaction","validated":true,"engine_result":"tesSUCCESS"`
	if follows["transactions"] {
		add(validated)
	}
	if follows["transactions_proposed"] {
		add(validated)
		add(`"type":"transaction","validated":false,"engine_result":"tesSUCCESS"`)
	}
	if follows["validations"] {
		add(`"type":"validationReceived","full":true`)
	}
	if follows["manifests"] {
		add(`"type":"manifestReceived","seq_manifest":1`)
	}
	if follows["consensus"] {
		add(`"type":"consensusPhase","consensus":"accepted"`)
	}
	if follows["server"] {
		add(`"type":"serverStatus","server_status":"full"`)
	}
	return frames
}

func (s *streamsSocket) write(frame string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.conn.WriteMessage(websocket.TextMessage, []byte(frame))
}

// streamsPush is one push a client got from streamsRippled.
type streamsPush struct {
	Type      string `json:"type"`
	Validated *bool  `json:"validated"`
	Seq       int    `json:"seq"`
	Socket    int    `json:"socket"`
}

// kind is the push's type, with a transaction told apart by whether it is validated.
func (p streamsPush) kind() string {
	if p.Type == "transaction" && p.Validated != nil {
		if *p.Validated {
			return "transaction:validated"
		}
		return "transaction:proposed"
	}
	return p.Type
}

// streamsLog collects a client's pushes in the background, so the client is never dropped as a
// slow consumer while a test waits on something else.
type streamsLog struct {
	mu     sync.Mutex
	pushes []streamsPush
	closed bool
}

func collectStreams(t *testing.T, pushes <-chan *pairingtypes.RelayReply) *streamsLog {
	t.Helper()
	log := &streamsLog{}
	go func() {
		for reply := range pushes {
			var push streamsPush
			if json.Unmarshal(reply.Data, &push) == nil {
				log.mu.Lock()
				log.pushes = append(log.pushes, push)
				log.mu.Unlock()
			}
		}
		log.mu.Lock()
		log.closed = true
		log.mu.Unlock()
	}()
	return log
}

// kindsAt tallies the kinds of the pushes that came for tick seq.
func (l *streamsLog) kindsAt(seq int) map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	kinds := map[string]int{}
	for _, push := range l.pushes {
		if push.Seq == seq {
			kinds[push.kind()]++
		}
	}
	return kinds
}

// lastSeq is the latest tick a push came for, 0 for none.
func (l *streamsLog) lastSeq() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	last := 0
	for _, push := range l.pushes {
		last = max(last, push.Seq)
	}
	return last
}

// kindsSince tallies the kinds of the pushes for ticks after seq.
func (l *streamsLog) kindsSince(seq int) map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	kinds := map[string]int{}
	for _, push := range l.pushes {
		if push.Seq > seq {
			kinds[push.kind()]++
		}
	}
	return kinds
}

// settledTick waits until every log has its pushes for a tick that later ticks have passed, and
// returns that tick: a tick whose frames have all arrived.
func settledTick(t *testing.T, logs ...*streamsLog) int {
	t.Helper()
	var seq int
	require.Eventually(t, func() bool {
		seq = 0
		for _, log := range logs {
			last := log.lastSeq()
			if last < 3 {
				return false
			}
			if seq == 0 || last < seq {
				seq = last
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond)
	return seq - 2
}

func streamsParamsWithVersion(version int, streams ...string) interface{} {
	list := make([]interface{}, len(streams))
	for i, stream := range streams {
		list[i] = stream
	}
	return []interface{}{map[string]interface{}{"streams": list, "api_version": version}}
}

func subscribeStreams(t *testing.T, manager *DirectWSSubscriptionManager, client string, params interface{}) (map[string]interface{}, <-chan *pairingtypes.RelayReply) {
	t.Helper()
	reply, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, params)
	require.NoError(t, err)
	var answer struct {
		Result map[string]interface{} `json:"result"`
	}
	require.NoError(t, json.Unmarshal(reply.Data, &answer))
	return answer.Result, pushes
}

func unsubscribeStreams(t *testing.T, manager *DirectWSSubscriptionManager, client string, params interface{}) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := manager.Unsubscribe(ctx, xrplRequest(t, "unsubscribe", `2`, params), "dapp", client, "ws-"+client, nil)
	require.NoError(t, err)
	return resp
}

// Subscriptions to streams share one connection, whatever streams each follows, and each client is
// handed the frames of its own streams and the subscribe answer's fields for them.
func TestXRPLStreamSharing_SubscriptionsToDifferentStreamsShareOneConnection(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	both, bothPushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger", "server"))
	require.Contains(t, both, "ledger_index")
	require.Contains(t, both, "server_status")

	ledger, ledgerPushes := subscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	require.Contains(t, ledger, "ledger_index")
	require.NotContains(t, ledger, "server_status", "the server stream's fields go only to a client that asked for it")

	server, serverPushes := subscribeStreams(t, manager, "10.0.0.3", streamsParams("server"))
	require.Contains(t, server, "server_status")
	require.NotContains(t, server, "ledger_index", "the ledger stream's fields go only to a client that asked for it")
	require.NotContains(t, server, "fee_base")

	require.Equal(t, 1, node.socketCount(), "one connection serves all three")
	require.Len(t, node.subscribeRequests(), 1, "the node is asked once")

	bothLog, ledgerLog, serverLog := collectStreams(t, bothPushes), collectStreams(t, ledgerPushes), collectStreams(t, serverPushes)
	seq := settledTick(t, bothLog, ledgerLog, serverLog)
	require.Equal(t, map[string]int{"ledgerClosed": 1, "serverStatus": 1}, bothLog.kindsAt(seq))
	require.Equal(t, map[string]int{"ledgerClosed": 1}, ledgerLog.kindsAt(seq))
	require.Equal(t, map[string]int{"serverStatus": 1}, serverLog.kindsAt(seq))
}

// A subscribe to a stream no open stream subscription follows opens one that follows it and every
// stream of the largest one open, so every client that comes later is served by that one. So clients
// asking for every set of the eight streams there is (rt_transactions is the proposed one) take at
// most one connection for each stream, and the url keeps room for subscriptions of other kinds.
func TestXRPLStreamSharing_EverySetOfStreamsLeavesTheURLRoom(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL()) // ten connections a url

	names := []string{"book_changes", "consensus", "ledger", "manifests", "server", "transactions", "transactions_proposed", "validations"}
	for set := 1; set < 1<<len(names); set++ {
		var streams []string
		for i, name := range names {
			if set&(1<<i) != 0 {
				streams = append(streams, name)
			}
		}
		client := fmt.Sprintf("10.1.%d.%d", set/256, set%256)
		_, pushes, err := subscribeXRPLFrom(t, manager, client, "ws-"+client, `1`, streamsParams(streams...))
		require.NoError(t, err, "streams %v", streams)
		drainPushes(pushes)
	}
	require.LessOrEqual(t, node.socketCount(), len(names), "at most one connection for each stream")

	// The url still has room for an account's subscription, which takes a connection of its own.
	_, pushes, err := subscribeXRPLFrom(t, manager, "10.2.0.1", "ws-account", `1`, accountParams("rAccount"))
	require.NoError(t, err)
	drainPushes(pushes)
}

// The same holds while the subscribes arrive together: a subscribe sees a stream subscription another
// one is opening, as it sees an open one.
func TestXRPLStreamSharing_SubscribesArrivingTogetherStayBounded(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	names := []string{"book_changes", "consensus", "ledger", "manifests", "server", "transactions", "transactions_proposed", "validations"}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var streams []string
			for bit, name := range names {
				if (i*37+11)&(1<<bit) != 0 {
					streams = append(streams, name)
				}
			}
			if len(streams) == 0 {
				streams = []string{"ledger"}
			}
			client := fmt.Sprintf("10.3.0.%d", i+1)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			_, pushes, err := manager.StartSubscription(ctx, xrplRequest(t, "subscribe", `1`, streamsParams(streams...)), "dapp", client, "ws-"+client, nil)
			if err != nil {
				errs <- fmt.Errorf("streams %v: %w", streams, err)
				return
			}
			if pushes != nil {
				drainPushes(pushes)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.LessOrEqual(t, node.socketCount(), len(names))
}

// A client leaving a stream subscription others share drops only its own streams' frames: the node
// is not told, and the others go on getting theirs. The last client out tells the node, naming the
// streams the subscription followed.
func TestXRPLStreamSharing_AnUnsubscribeDropsOnlyThatClient(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	_, bothPushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger", "transactions"))
	_, ledgerPushes := subscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	require.Equal(t, 1, node.socketCount())
	bothLog, ledgerLog := collectStreams(t, bothPushes), collectStreams(t, ledgerPushes)
	settledTick(t, bothLog, ledgerLog)

	resp := unsubscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	require.JSONEq(t, `{"jsonrpc":"2.0","id":2,"result":{}}`, string(resp))
	require.Empty(t, node.unsubscribeRequests(), "the node still publishes for the other client")
	require.Eventually(t, func() bool {
		ledgerLog.mu.Lock()
		defer ledgerLog.mu.Unlock()
		return ledgerLog.closed
	}, 5*time.Second, 10*time.Millisecond, "the client that left is released")

	after := bothLog.lastSeq()
	require.Eventually(t, func() bool { return bothLog.lastSeq() > after+2 }, 5*time.Second, 10*time.Millisecond)
	seq := bothLog.lastSeq() - 1
	require.Equal(t, map[string]int{"ledgerClosed": 1, "transaction:validated": 1}, bothLog.kindsAt(seq))

	resp = unsubscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger", "transactions"))
	require.JSONEq(t, `{"jsonrpc":"2.0","id":2,"result":{}}`, string(resp))
	unsubscribes := node.unsubscribeRequests()
	require.Len(t, unsubscribes, 1)
	require.ElementsMatch(t, []string{"ledger", "transactions"}, unsubscribes[0])
}

// One client's two subscribes to streams one stream subscription follows are both served on it, and
// each is unsubscribed by its own params: the other one's frames keep coming.
func TestXRPLStreamSharing_AClientsTwoSubscribesOnOneSubscriptionEndOneAtATime(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	_, otherPushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger", "validations"))
	drainPushes(otherPushes)

	_, pushes := subscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	secondReply, secondPushes, err := subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-10.0.0.2", `3`, streamsParams("validations"))
	require.NoError(t, err)
	require.Nil(t, secondPushes, "the second subscribe's frames come on the client's one stream")
	require.JSONEq(t, `{"jsonrpc":"2.0","id":3,"result":{}}`, string(secondReply.Data))
	require.Equal(t, 1, node.socketCount())

	log := collectStreams(t, pushes)
	seq := settledTick(t, log)
	require.Equal(t, map[string]int{"ledgerClosed": 1, "validationReceived": 1}, log.kindsAt(seq))

	resp := unsubscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	require.JSONEq(t, `{"jsonrpc":"2.0","id":2,"result":{}}`, string(resp))
	since := log.lastSeq()
	require.Eventually(t, func() bool { return log.lastSeq() > since+3 }, 5*time.Second, 10*time.Millisecond)
	kinds := log.kindsSince(since + 1)
	require.NotContains(t, kinds, "ledgerClosed", "the ledger subscribe ended")
	require.Positive(t, kinds["validationReceived"], "the validations subscribe goes on")
	require.Empty(t, node.unsubscribeRequests())
}

// Each subscribe a client holds on a stream subscription takes a place under the per-client cap, as
// it did when it took a connection of its own: a subscribe past the client's share is refused,
// however its streams are written, on any of the client's connections. One the client holds already,
// sent again with the same params, takes no other place. Each subscribe the client holds is handed a
// frame of its stream once, as before.
func TestXRPLStreamSharing_EachSubscribeAClientHoldsTakesAPlace(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL()) // ten connections a url, so five places a client

	_, pushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger"))
	log := collectStreams(t, pushes)
	for i, streams := range [][]string{
		{"ledger", "ledger"},
		{"ledger", "ledger", "ledger"},
		{"ledger", "ledger", "ledger", "ledger"},
		{"ledger", "ledger", "ledger", "ledger", "ledger"},
	} {
		_, more, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-10.0.0.1", fmt.Sprint(10+i), streamsParams(streams...))
		require.NoError(t, err, "subscribe %d of the client's five", i+2)
		require.Nil(t, more, "its frames come on the client's one stream")
	}

	_, _, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-10.0.0.1", `20`, streamsParams("ledger", "ledger", "ledger", "ledger", "ledger", "ledger"))
	require.ErrorIs(t, err, errTooManyXRPLSubscriptions, "a sixth subscribe")
	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-other", `21`, streamsParams("ledger", "server"))
	require.ErrorIs(t, err, errTooManyXRPLSubscriptions, "a sixth subscribe, on another of the client's connections")

	_, _, err = subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-10.0.0.1", `22`, streamsParams("ledger", "ledger"))
	require.NoError(t, err, "a subscribe the client holds, sent again")
	_, again, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-again", `23`, streamsParams("ledger"))
	require.NoError(t, err, "a subscribe the client holds, sent on another of its connections")
	drainPushes(again)

	_, otherPushes := subscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	otherLog := collectStreams(t, otherPushes)
	require.Equal(t, 1, node.socketCount())

	seq := settledTick(t, log, otherLog)
	require.Equal(t, map[string]int{"ledgerClosed": 5}, log.kindsAt(seq), "a frame for each of the five subscribes the client holds")
	require.Equal(t, map[string]int{"ledgerClosed": 1}, otherLog.kindsAt(seq))
}

// A stream subscription follows the proposed transaction stream rather than both: a connection that
// followed both would get each validated transaction twice with nothing to tell the copies apart. The
// proposed stream carries every validated transaction too, so a client that asked for transactions
// is handed those, one that asked for the proposed stream every one, and one that asked for both
// gets a validated transaction twice, as rippled sends it to a connection following both.
func TestXRPLStreamSharing_TheTransactionStreamsAreToldApart(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	_, proposedPushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("transactions_proposed"))
	_, validatedPushes := subscribeStreams(t, manager, "10.0.0.2", streamsParams("transactions"))
	_, bothPushes := subscribeStreams(t, manager, "10.0.0.3", streamsParams("transactions", "rt_transactions"))
	require.Equal(t, 1, node.socketCount())
	for _, streams := range node.subscribeRequests() {
		require.NotContains(t, streams, "transactions", "the node is never asked for both transaction streams on one connection")
	}

	proposedLog, validatedLog, bothLog := collectStreams(t, proposedPushes), collectStreams(t, validatedPushes), collectStreams(t, bothPushes)
	seq := settledTick(t, proposedLog, validatedLog, bothLog)
	require.Equal(t, map[string]int{"transaction:validated": 1, "transaction:proposed": 1}, proposedLog.kindsAt(seq))
	require.Equal(t, map[string]int{"transaction:validated": 1}, validatedLog.kindsAt(seq))
	require.Equal(t, map[string]int{"transaction:validated": 2, "transaction:proposed": 1}, bothLog.kindsAt(seq))
}

// A restore after the connection drops re-subscribes the streams the stream subscription follows,
// and each client is still handed its own.
func TestXRPLStreamSharing_ARestoreResubscribesEveryStream(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	_, bothPushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger", "consensus"))
	_, ledgerPushes := subscribeStreams(t, manager, "10.0.0.2", streamsParams("ledger"))
	bothLog, ledgerLog := collectStreams(t, bothPushes), collectStreams(t, ledgerPushes)
	settledTick(t, bothLog, ledgerLog)

	node.dropAll()
	require.Eventually(t, func() bool { return len(node.subscribeRequests()) >= 2 }, 10*time.Second, 20*time.Millisecond, "the subscription is restored")
	restored := node.subscribeRequests()[1]
	require.ElementsMatch(t, []string{"consensus", "ledger"}, restored)

	after := max(bothLog.lastSeq(), ledgerLog.lastSeq())
	require.Eventually(t, func() bool {
		return bothLog.lastSeq() > after+2 && ledgerLog.lastSeq() > after+2
	}, 10*time.Second, 20*time.Millisecond, "both clients get pushes again")
	seq := min(bothLog.lastSeq(), ledgerLog.lastSeq()) - 1
	require.Equal(t, map[string]int{"ledgerClosed": 1, "consensusPhase": 1}, bothLog.kindsAt(seq))
	require.Equal(t, map[string]int{"ledgerClosed": 1}, ledgerLog.kindsAt(seq))
}

// Subscribes with different api_versions never share: the version sets the shape of what the node
// sends on the connection.
func TestXRPLStreamSharing_EachAPIVersionHasItsOwn(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamsRippled(t)
	manager := streamingManager(t, nil, node.URL())

	_, pushes := subscribeStreams(t, manager, "10.0.0.1", streamsParams("ledger"))
	drainPushes(pushes)
	_, pushes = subscribeStreams(t, manager, "10.0.0.2", streamsParamsWithVersion(2, "ledger"))
	drainPushes(pushes)
	_, pushes = subscribeStreams(t, manager, "10.0.0.3", streamsParamsWithVersion(2, "ledger"))
	drainPushes(pushes)
	require.Equal(t, 2, node.socketCount())
}

// A subscribe that follows an account or a book beside its streams keeps a connection of its own: a
// transaction frame does not say which account or book it is for.
func TestXRPLStreamSharing_StreamsBesideAnAccountAreNotShared(t *testing.T) {
	withFreshRelayHoldoff(t)
	node := newStreamingRippled(t, "ok")
	manager := streamingManager(t, nil, node.URL())

	_, pushes, err := subscribeXRPLFrom(t, manager, "10.0.0.1", "ws-a", `1`, streamsParams("ledger", "transactions"))
	require.NoError(t, err)
	drainPushes(pushes)
	mixed := []interface{}{map[string]interface{}{"streams": []interface{}{"ledger"}, "accounts": []interface{}{"rAccount"}}}
	_, pushes, err = subscribeXRPLFrom(t, manager, "10.0.0.2", "ws-b", `1`, mixed)
	require.NoError(t, err)
	drainPushes(pushes)
	require.Equal(t, 2, node.socketCount())
}

func TestXRPLStreams_CoversAndCanonical(t *testing.T) {
	proposed := xrplStreamTransactionsProposed | xrplStreamLedger
	require.True(t, proposed.covers(xrplStreamTransactions), "the proposed stream carries every validated transaction")
	require.True(t, proposed.covers(xrplStreamTransactions|xrplStreamTransactionsProposed|xrplStreamLedger))
	require.False(t, xrplStreamTransactions.covers(xrplStreamTransactionsProposed))
	require.False(t, xrplStreamLedger.covers(xrplStreamServer))
	require.Equal(t, xrplStreamTransactionsProposed, (xrplStreamTransactions | xrplStreamTransactionsProposed).canonical())
	require.Equal(t, xrplStreamTransactions|xrplStreamLedger, (xrplStreamTransactions | xrplStreamLedger).canonical())
}

func TestXRPLStreamsOnly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fields  map[string]interface{}
		streams xrplStreams
		ok      bool
	}{
		{"streams", map[string]interface{}{"streams": []interface{}{"ledger", "server"}}, xrplStreamLedger | xrplStreamServer, true},
		{"the proposed stream's old name", map[string]interface{}{"streams": []interface{}{"rt_transactions"}}, xrplStreamTransactionsProposed, true},
		{"an empty accounts list beside", map[string]interface{}{"streams": []interface{}{"ledger"}, "accounts": []interface{}{}}, xrplStreamLedger, true},
		{"an account beside", map[string]interface{}{"streams": []interface{}{"ledger"}, "accounts": []interface{}{"rA"}}, 0, false},
		{"a book beside", map[string]interface{}{"streams": []interface{}{"ledger"}, "books": []interface{}{map[string]interface{}{}}}, 0, false},
		{"an account's history beside", map[string]interface{}{"streams": []interface{}{"ledger"}, rippledAccountHistoryField: map[string]interface{}{"account": "rA"}}, 0, false},
		{"no streams", map[string]interface{}{"accounts": []interface{}{"rA"}}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streams, ok := xrplStreamsOnly(tc.fields)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.streams, streams)
		})
	}
}

func TestXRPLFrameCopies(t *testing.T) {
	validated := []byte(`{"type":"transaction","validated":true}`)
	proposed := []byte(`{"type":"transaction","validated":false}`)
	ledger := []byte(`{"type":"ledgerClosed"}`)
	sub := func(streams xrplStreams) xrplStreamSubscribe { return xrplStreamSubscribe{streams: streams} }

	onProposed := xrplStreamTransactionsProposed | xrplStreamLedger
	require.Equal(t, 1, xrplFrameCopies(validated, onProposed, []xrplStreamSubscribe{sub(xrplStreamTransactions)}))
	require.Equal(t, 0, xrplFrameCopies(proposed, onProposed, []xrplStreamSubscribe{sub(xrplStreamTransactions)}))
	require.Equal(t, 2, xrplFrameCopies(validated, onProposed, []xrplStreamSubscribe{sub(xrplStreamTransactions | xrplStreamTransactionsProposed)}))
	require.Equal(t, 1, xrplFrameCopies(proposed, onProposed, []xrplStreamSubscribe{sub(xrplStreamTransactions | xrplStreamTransactionsProposed)}))
	require.Equal(t, 0, xrplFrameCopies(validated, onProposed, []xrplStreamSubscribe{sub(xrplStreamLedger)}))
	require.Equal(t, 1, xrplFrameCopies(validated, xrplStreamTransactions, []xrplStreamSubscribe{sub(xrplStreamTransactions)}))

	// One copy for each of the client's subscribes that follows the stream, as each would get on a
	// connection of its own.
	require.Equal(t, 2, xrplFrameCopies(ledger, onProposed, []xrplStreamSubscribe{sub(xrplStreamLedger), sub(xrplStreamLedger | xrplStreamTransactions)}))
	require.Equal(t, 1, xrplFrameCopies([]byte(`{"type":"somethingNew"}`), onProposed, []xrplStreamSubscribe{sub(xrplStreamLedger)}))
}

func TestFilterXRPLStreamResult(t *testing.T) {
	result := json.RawMessage(`{"ledger_index":5,"fee_base":10,"server_status":"full","load_factor":256,"other":1}`)
	require.JSONEq(t, `{"ledger_index":5,"fee_base":10,"other":1}`, string(filterXRPLStreamResult(result, xrplStreamLedger)))
	require.JSONEq(t, `{"server_status":"full","load_factor":256,"other":1}`, string(filterXRPLStreamResult(result, xrplStreamServer)))
	require.JSONEq(t, string(result), string(filterXRPLStreamResult(result, xrplStreamLedger|xrplStreamServer)))
	require.JSONEq(t, `{"other":1}`, string(filterXRPLStreamResult(result, xrplStreamTransactions)))
	require.JSONEq(t, `{}`, string(filterXRPLStreamResult(json.RawMessage(`{}`), xrplStreamTransactions)))
}
