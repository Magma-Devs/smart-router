package chainlib

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	fasthttpws "github.com/fasthttp/websocket"
	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// connectionEndFields is the event's allowlist: every field docs/CONNECTION-END-EVENT.md lists and
// the two the logger adds. A field outside it fails every test that reads an event.
var connectionEndFields = []string{
	"api_interface", "chain", "close_code", "close_reason", "connection", "customer", "duration_ms",
	"event", "frames", "level", "message", "pushes", "rate_limited", "schema", "subscriptions", "time",
}

// captureConnectionEnds turns on the in-memory log sink, which LogEvent writes to like the others,
// and returns a reader for the connection_end events written for customer since. Each test names a
// customer of its own, so a connection another test left behind is not counted.
func captureConnectionEnds(t *testing.T, customer string) func() []map[string]any {
	t.Helper()
	utils.EnableDebugLogBuffer(200000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	return func() []map[string]any {
		var events []map[string]any
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000) {
			if !strings.Contains(string(record), `"event":"connection_end"`) {
				continue
			}
			var event map[string]any
			require.NoError(t, json.Unmarshal(record, &event), string(record))
			if event["customer"] == customer {
				t.Logf("connection_end: %s", strings.TrimSpace(string(record)))
				events = append(events, event)
			}
		}
		return events
	}
}

// onlyConnectionEnd waits for the customer's connection to end and returns its one event, failing
// on a second one and on a field outside the allowlist.
func onlyConnectionEnd(t *testing.T, read func() []map[string]any) map[string]any {
	t.Helper()
	require.Eventually(t, func() bool { return len(read()) > 0 }, 10*time.Second, 20*time.Millisecond,
		"the connection ended without a connection_end event")
	// A second event would follow the first at once: both come from the handler's way out.
	time.Sleep(100 * time.Millisecond)
	events := read()
	require.Len(t, events, 1, "exactly one connection_end per connection")
	fields := make([]string, 0, len(events[0]))
	for field := range events[0] {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	for _, field := range fields {
		require.Contains(t, connectionEndFields, field, "a field outside the event's allowlist")
	}
	require.Equal(t, "connection_end", events[0]["message"])
	require.Equal(t, "info", events[0]["level"])
	require.Equal(t, float64(1), events[0]["schema"])
	require.Equal(t, "ETH1", events[0]["chain"])
	require.Equal(t, "jsonrpc", events[0]["api_interface"])
	return events[0]
}

// connectionEndListener serves a JSON-RPC listener with relaySender and manager behind it and
// returns its address and the function that shuts it down.
func connectionEndListener(t *testing.T, relaySender RelaySender, manager WSSubscriptionManager) (addr string, shutdown func()) {
	t.Helper()
	serveCtx, cancelServe := context.WithCancel(context.Background())
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	listener, addr := startTestJsonRPCListenerWithSubscriptions(t, serveCtx, common.DEFAULT_HEALTH_PATH, relaySender, logger, manager)
	stopped := false
	shutdown = func() {
		if stopped {
			return
		}
		stopped = true
		cancelServe()
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		_ = listener.Shutdown(shutdownCtx)
	}
	t.Cleanup(shutdown)
	return addr, shutdown
}

func dialAs(t *testing.T, addr, customer string, header http.Header) *websocket.Conn {
	t.Helper()
	if header == nil {
		header = http.Header{}
	}
	header.Set("customer-id", customer)
	client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", header)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

const plainFrame = `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`

// A client that sends a close frame: the event names the client and its code, counts the frames it
// sent, and carries the connection id each of its relays carried.
func TestConnectionEnd_ClientClosed(t *testing.T) {
	const customer = "connection-end-client-closed"
	read := captureConnectionEnds(t, customer)
	relay := newWSRelay()
	addr, _ := connectionEndListener(t, relay, nil)
	client := dialAs(t, addr, customer, nil)

	for range 2 {
		require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(plainFrame)))
		_, _, err := client.ReadMessage()
		require.NoError(t, err)
	}
	require.NoError(t, client.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "client_closed", event["close_reason"])
	require.Equal(t, float64(websocket.CloseNormalClosure), event["close_code"])
	require.Equal(t, float64(2), event["frames"])
	require.Equal(t, float64(0), event["rate_limited"])
	require.Equal(t, float64(0), event["subscriptions"])
	require.Equal(t, float64(0), event["pushes"])
	require.GreaterOrEqual(t, event["duration_ms"], float64(0))

	// relay_end writes the connection's GUID under `connection`, read from each relay's context.
	relay.mu.Lock()
	defer relay.mu.Unlock()
	require.NotEmpty(t, relay.calls)
	for _, call := range relay.calls {
		connection, found := utils.GetConnectionIdentifier(call.ctx)
		require.True(t, found)
		require.Equal(t, strconv.FormatUint(connection, 10), event["connection"], "the id the connection's relays carry")
	}
}

// A client whose socket ends without a close frame: the client still, with the code the WebSocket
// protocol keeps for that (1006).
func TestConnectionEnd_ClientGoneWithoutACloseFrame(t *testing.T) {
	const customer = "connection-end-client-gone"
	read := captureConnectionEnds(t, customer)
	addr, _ := connectionEndListener(t, newWSRelay(), nil)
	client := dialAs(t, addr, customer, nil)

	require.NoError(t, client.UnderlyingConn().Close())

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "client_closed", event["close_reason"])
	require.Equal(t, float64(websocket.CloseAbnormalClosure), event["close_code"])
	require.Equal(t, float64(0), event["frames"])
}

// A client whose socket is reset: the kernel fails the read with a reset where a socket that ends
// gives it the end of the stream. The client still, with the same 1006.
func TestConnectionEnd_ClientReset(t *testing.T) {
	const customer = "connection-end-client-reset"
	read := captureConnectionEnds(t, customer)
	addr, _ := connectionEndListener(t, newWSRelay(), nil)
	client := dialAs(t, addr, customer, nil)

	tcp, ok := client.UnderlyingConn().(*net.TCPConn)
	require.True(t, ok, "the test dials without TLS")
	// With no linger, Close sends a reset in place of the end of the stream.
	require.NoError(t, tcp.SetLinger(0))
	require.NoError(t, tcp.Close())

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "client_closed", event["close_reason"])
	require.Equal(t, float64(websocket.CloseAbnormalClosure), event["close_code"])
	require.Equal(t, float64(0), event["frames"])
}

// The idle limit: the router closes the connection with 1000, and the event says the idle limit did.
func TestConnectionEnd_IdleTimeout(t *testing.T) {
	previousIdleTime := GetMaxIdleTimeInSeconds()
	SetMaxIdleTimeInSeconds(1)
	defer SetMaxIdleTimeInSeconds(previousIdleTime)

	const customer = "connection-end-idle"
	read := captureConnectionEnds(t, customer)
	addr, _ := connectionEndListener(t, newWSRelay(), nil)
	dialAs(t, addr, customer, nil)

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "idle_timeout", event["close_reason"])
	require.Equal(t, float64(websocket.CloseNormalClosure), event["close_code"])
	require.GreaterOrEqual(t, event["duration_ms"], float64(1000))
}

// The router shutting down closes every connection with 1001.
func TestConnectionEnd_RouterShutdown(t *testing.T) {
	const customer = "connection-end-shutdown"
	read := captureConnectionEnds(t, customer)
	addr, shutdown := connectionEndListener(t, newWSRelay(), nil)
	dialAs(t, addr, customer, nil)

	shutdown()

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "router_shutdown", event["close_reason"])
	require.Equal(t, float64(websocket.CloseGoingAway), event["close_code"])
}

// A subscription the router ended for a reason the client hears by its socket closing with 1013:
// the event names which, and counts the subscribe and the push that reached the writer.
func TestConnectionEnd_SubscriptionEndedByTheRouter(t *testing.T) {
	for _, tc := range []struct {
		endErr error
		reason string
	}{
		{ErrSubscriptionClientTooSlow, "client_too_slow"},
		{ErrSubscriptionUpstreamLost, "subscription_lost"},
		{ErrSubscriptionUpstreamLeftRotation, "subscription_left_rotation"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			customer := "connection-end-" + tc.reason
			read := captureConnectionEnds(t, customer)
			addr, _ := connectionEndListener(t, newWSSubscribeRelay(), endingSubscriptions{endErr: tc.endErr})
			client := dialAs(t, addr, customer, nil)
			require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(subscribeFrame)))

			event := onlyConnectionEnd(t, read)
			require.Equal(t, tc.reason, event["close_reason"])
			require.Equal(t, float64(websocket.CloseTryAgainLater), event["close_code"])
			require.Equal(t, float64(1), event["frames"])
			require.Equal(t, float64(1), event["subscriptions"])
			require.Equal(t, float64(1), event["pushes"])
		})
	}
}

// floodingSubscriptions acknowledges a subscribe and pushes more than a client that never reads can
// take, so the connection's writer runs into its write deadline.
type floodingSubscriptions struct{ WSSubscriptionManager }

func (floodingSubscriptions) StartSubscription(context.Context, ProtocolMessage, string, string, string, *metrics.RelayMetrics) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	push := []byte(`{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":"` + strings.Repeat("0", 1<<20) + `"}}`)
	replies := make(chan *pairingtypes.RelayReply, 64)
	for range cap(replies) {
		replies <- &pairingtypes.RelayReply{Data: push}
	}
	close(replies)
	return &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)}, replies, nil
}

func (floodingSubscriptions) UnsubscribeAll(context.Context, string, string, string, *metrics.RelayMetrics) error {
	return nil
}

// A client that stopped reading: the write deadline ends the writer, and the event says a write
// failed. The client sent no close frame and the router decided no close, so no code is written.
func TestConnectionEnd_WriteFailed(t *testing.T) {
	previousTimeout := GetWebSocketWriteTimeout()
	SetWebSocketWriteTimeout(200 * time.Millisecond)
	defer SetWebSocketWriteTimeout(previousTimeout)

	const customer = "connection-end-write-failed"
	read := captureConnectionEnds(t, customer)
	addr, _ := connectionEndListener(t, newWSSubscribeRelay(), floodingSubscriptions{})
	client := dialAs(t, addr, customer, nil)
	// One subscribe, then the client reads nothing: 64 MiB of pushes fill the socket's buffers.
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(subscribeFrame)))

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "write_failed", event["close_reason"])
	require.NotContains(t, event, "close_code")
	require.Equal(t, float64(1), event["subscriptions"])
}

// Bytes that are not a WebSocket frame end the read without a close frame from the client.
func TestConnectionEnd_ReadError(t *testing.T) {
	const customer = "connection-end-read-error"
	read := captureConnectionEnds(t, customer)
	addr, _ := connectionEndListener(t, newWSRelay(), nil)
	client := dialAs(t, addr, customer, nil)

	// A text frame with all three reserved bits set, which no extension was negotiated for.
	_, err := client.UnderlyingConn().Write([]byte{0xF1, 0x80, 0, 0, 0, 0})
	require.NoError(t, err)

	event := onlyConnectionEnd(t, read)
	require.Equal(t, "read_error", event["close_reason"])
	require.NotContains(t, event, "close_code")
}

// Frames the connection's rate limit refuses are counted here and nowhere else: they are not
// relays, so no relay_end is written for them.
func TestConnectionEnd_CountsRateLimitedFrames(t *testing.T) {
	const customer = "connection-end-rate-limited"
	read := captureConnectionEnds(t, customer)
	relay := newWSRelay()
	addr, _ := connectionEndListener(t, relay, nil)
	client := dialAs(t, addr, customer, http.Header{WebSocketRateLimitHeader: {"1"}})

	const frames = 6
	for range frames {
		require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(plainFrame)))
		_, _, err := client.ReadMessage()
		require.NoError(t, err, "a refused frame is answered too")
	}
	require.NoError(t, client.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))

	event := onlyConnectionEnd(t, read)
	require.Equal(t, float64(frames), event["frames"])
	relay.mu.Lock()
	relayed := 0
	for _, call := range relay.calls {
		if call.method == "ParseRelay" {
			relayed++
		}
	}
	relay.mu.Unlock()
	// The limit's window is a second of wall clock, so how many it refused is read from what
	// reached the router: every frame is either a relay or a refused one.
	require.Equal(t, float64(frames-relayed), event["rate_limited"])
	require.Greater(t, event["rate_limited"], float64(0), "six frames at once against a limit of one a second")
}

// A connection that names no customer writes none, as relay_end does, and the listeners' default
// id is not a customer.
func TestConnectionEnd_NoCustomer(t *testing.T) {
	require.Equal(t, "", connectionEndCustomer(""))
	require.Equal(t, "", connectionEndCustomer(metrics.CustomerNone))
	require.Equal(t, "acme", connectionEndCustomer("acme"))
	long := strings.Repeat("é", 100) // 200 bytes
	cut := connectionEndCustomer(long)
	require.LessOrEqual(t, len(cut), connectionEndCustomerLimit)
	require.True(t, strings.HasPrefix(long, cut))
	require.Equal(t, "a�b", connectionEndCustomer("a\xffb"))
}

// Nothing the client sent beside its customer id reaches the event: not its address, a header, the
// url it dialed or a frame's body.
func TestConnectionEnd_CarriesNothingTheClientSent(t *testing.T) {
	const customer = "connection-end-secrets"
	read := captureConnectionEnds(t, customer)
	addr, _ := connectionEndListener(t, newWSRelay(), nil)

	header := http.Header{
		"customer-id":     {customer},
		"Authorization":   {"Bearer header-secret-token"},
		"X-Api-Key":       {"header-secret-key"},
		"X-Forwarded-For": {"203.0.113.7"},
		"Origin":          {"https://origin-secret.example"},
	}
	client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws?apikey=query-secret-key", header)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","method":"eth_call","params":["body-secret-payload","https://user:url-secret-password@node.example/path-secret-key?key=url-secret-query"],"id":1}`)))
	_, _, err = client.ReadMessage()
	require.NoError(t, err)
	require.NoError(t, client.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "close-secret-text")))

	event := onlyConnectionEnd(t, read)
	line, err := json.Marshal(event)
	require.NoError(t, err)
	// The client's own address is looked for by its IP: its port alone is five digits, which the
	// connection id or the time can hold by chance.
	for _, secret := range []string{
		"header-secret-token", "header-secret-key", "203.0.113.7", "origin-secret", "query-secret-key",
		"body-secret-payload", "url-secret-password", "path-secret-key", "url-secret-query", "node.example",
		"close-secret-text", "127.0.0.1", addr,
	} {
		require.NotContains(t, string(line), secret)
	}
}

// The rules connectionCloseOf applies, in the order docs/CONNECTION-END-EVENT.md lists them. The
// handler leaving without its read loop having ended is a panic, which no test can drive through a
// live connection: the process would end with it.
func TestConnectionCloseOf_FirstRuleWins(t *testing.T) {
	clientClose := &fasthttpws.CloseError{Code: websocket.CloseNormalClosure}
	timeout := errors.New("i/o timeout")
	idle := &routerClose{reason: connectionCloseIdle, code: websocket.CloseNormalClosure}
	tooSlow := &routerClose{reason: connectionCloseClientTooSlow, code: websocket.CloseTryAgainLater}
	// A reset as the read returns it, and the two errors the library's reply to a ping returns
	// through the read when the client is gone: failed writes, which are not the read's reset.
	reset := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
	replyReset := &net.OpError{Op: "write", Net: "tcp", Err: os.NewSyscallError("write", syscall.ECONNRESET)}
	replyBrokenPipe := &net.OpError{Op: "write", Net: "tcp", Err: os.NewSyscallError("write", syscall.EPIPE)}

	for _, tc := range []struct {
		name          string
		readLoopEnded bool
		readErr       error
		routerClosed  *routerClose
		shuttingDown  bool
		writeFailed   bool
		reason        string
		code          int
	}{
		{name: "the handler left without its read loop ending", readLoopEnded: false, readErr: clientClose, routerClosed: idle, shuttingDown: true, writeFailed: true, reason: "router_error"},
		{name: "a close the router decided beats everything after", readLoopEnded: true, readErr: clientClose, routerClosed: idle, shuttingDown: true, writeFailed: true, reason: "idle_timeout", code: 1000},
		{name: "shutdown beats the client's own close", readLoopEnded: true, readErr: clientClose, shuttingDown: true, writeFailed: true, reason: "router_shutdown", code: 1001},
		{name: "the client's close beats a failed write", readLoopEnded: true, readErr: clientClose, writeFailed: true, reason: "client_closed", code: 1000},
		{name: "the idle limit beats a reset", readLoopEnded: true, readErr: reset, routerClosed: idle, writeFailed: true, reason: "idle_timeout", code: 1000},
		{name: "the router's 1013 close beats a reset", readLoopEnded: true, readErr: reset, routerClosed: tooSlow, writeFailed: true, reason: "client_too_slow", code: 1013},
		{name: "shutdown beats a reset", readLoopEnded: true, readErr: reset, shuttingDown: true, writeFailed: true, reason: "router_shutdown", code: 1001},
		{name: "a reset beats a failed write", readLoopEnded: true, readErr: reset, writeFailed: true, reason: "client_closed", code: 1006},
		{name: "a reset", readLoopEnded: true, readErr: reset, reason: "client_closed", code: 1006},
		{name: "a failed write", readLoopEnded: true, readErr: timeout, writeFailed: true, reason: "write_failed"},
		{name: "a ping's reply that failed is a failed write when the writer failed too", readLoopEnded: true, readErr: replyReset, writeFailed: true, reason: "write_failed"},
		{name: "a ping's reply that failed with a reset is a failed write, not the read's reset", readLoopEnded: true, readErr: replyReset, reason: "write_failed"},
		{name: "a ping's reply that failed with a broken pipe is a failed write", readLoopEnded: true, readErr: replyBrokenPipe, reason: "write_failed"},
		{name: "any other read error", readLoopEnded: true, readErr: timeout, reason: "read_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reason, code := connectionCloseOf(tc.readLoopEnded, tc.readErr, tc.routerClosed, tc.shuttingDown, tc.writeFailed)
			require.Equal(t, tc.reason, reason)
			require.Equal(t, tc.code, code)
		})
	}
}

// One close frame ends a connection, so the first close the router decides on is the one reported.
func TestConnectionEndState_FirstRouterCloseWins(t *testing.T) {
	state := &connectionEndState{}
	state.closedByRouter(connectionCloseClientTooSlow, websocket.CloseTryAgainLater)
	state.closedByRouter(connectionCloseIdle, websocket.CloseNormalClosure)
	require.Equal(t, routerClose{reason: connectionCloseClientTooSlow, code: websocket.CloseTryAgainLater}, *state.routerClosed.Load())
}

// lockedBuffer is a log sink the handler's goroutine writes while the test reads.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The event is written whatever the log level is: a router at warn writes it to stderr too, while
// the connection's narrative lines stay out.
func TestConnectionEnd_WrittenAtWarn(t *testing.T) {
	stderr := &lockedBuffer{}
	restore := utils.SetStdLogger(zerolog.New(stderr).Level(zerolog.WarnLevel))
	defer restore()

	const customer = "connection-end-at-warn"
	addr, _ := connectionEndListener(t, newWSRelay(), nil)
	client := dialAs(t, addr, customer, nil)
	require.NoError(t, client.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))

	mine := `"customer":"` + customer + `"`
	require.Eventually(t, func() bool { return strings.Contains(stderr.String(), mine) }, 10*time.Second, 20*time.Millisecond,
		"a router at warn wrote no connection_end")
	time.Sleep(100 * time.Millisecond)
	var events int
	for _, line := range strings.Split(stderr.String(), "\n") {
		if strings.Contains(line, mine) {
			events++
			require.Contains(t, line, `"event":"connection_end"`)
			require.Contains(t, line, `"level":"info"`)
		}
		require.NotContains(t, line, "consumer websocket manager", "the level still filters the narrative lines")
	}
	require.Equal(t, 1, events)
}
