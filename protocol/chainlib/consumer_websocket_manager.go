package chainlib

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/goccy/go-json"
	"github.com/gofiber/websocket/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/cacheformat"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/tidwall/gjson"
)

var (
	WebSocketRateLimit   = -1               // rate limit requests per second on websocket connection
	WebSocketBanDuration = time.Duration(0) // once rate limit is reached, will not allow new incoming message for a duration
)

// How long a connection may go without traffic in either direction before the
// router closes it. Same shape as the keep-alive interval below and for the same
// reason: it is written once from a startup flag but read by every live
// connection's idle reaper, so a test that shortens it would otherwise race the
// connections already running.
var maxIdleTimeInSeconds = func() *atomic.Int64 {
	idleTime := &atomic.Int64{}
	idleTime.Store(DefaultMaxIdleTimeInSeconds)
	return idleTime
}()

func SetMaxIdleTimeInSeconds(seconds int64) {
	maxIdleTimeInSeconds.Store(seconds)
}

func GetMaxIdleTimeInSeconds() int64 {
	return maxIdleTimeInSeconds.Load()
}

// The server pings a live connection every keep-alive interval. Proxies in front
// of the router (Cloudflare, the Envoy Gateway) close a silent WebSocket after
// ~2 minutes and send no close frame, so an idle subscription reaches the client
// as a transport error rather than an unsubscribe; pinging inside that window
// keeps it open. The interval is a startup flag, held in an atomic so tests can
// shorten it while other connections are running. Zero or less disables pings.
var webSocketKeepAliveInterval = func() *atomic.Int64 {
	interval := &atomic.Int64{}
	interval.Store(int64(DefaultWebSocketKeepAliveInterval))
	return interval
}()

func SetWebSocketKeepAliveInterval(interval time.Duration) {
	webSocketKeepAliveInterval.Store(int64(interval))
}

func GetWebSocketKeepAliveInterval() time.Duration {
	return time.Duration(webSocketKeepAliveInterval.Load())
}

// How long one frame write may take before the router gives up on the client. A
// client that stopped reading blocks the writer inside WriteMessage once the socket
// buffers fill; without a bound that pins the writer, every sender waiting on it,
// and the handler that waits for the writer on return. On the deadline the write
// fails, the writer exits, and the read loop tears the connection down. Same shape
// as the two tunables above. Zero or less disables the deadline, which removes the
// only bound on such a client.
var webSocketWriteTimeout = func() *atomic.Int64 {
	timeout := &atomic.Int64{}
	timeout.Store(int64(DefaultWebSocketWriteTimeout))
	return timeout
}()

func SetWebSocketWriteTimeout(timeout time.Duration) {
	webSocketWriteTimeout.Store(int64(timeout))
}

func GetWebSocketWriteTimeout() time.Duration {
	return time.Duration(webSocketWriteTimeout.Load())
}

// WebSocketKeepAliveOutlivesIdleReaper reports whether the two tunables together let
// a quiet connection live for as long as its client keeps the socket open: the
// keep-alive pings stop the proxy in front of the router from reaping it, and with
// the idle limit off the router never will either. That is what an operator who
// disables the idle limit asked for, but before the keep-alive existed the proxy
// reaped such a connection within minutes anyway, so the combination deserves a
// warning at startup rather than silence.
func WebSocketKeepAliveOutlivesIdleReaper(keepAlive time.Duration, maxIdleSeconds int64) bool {
	return keepAlive > 0 && maxIdleSeconds <= 0
}

// WebSocketWriteTimeoutUnbounded reports whether nothing bounds a frame write. The
// deadline is the only thing that ends a write to a client that stopped reading: with
// it off, WriteMessage never returns, the writer never closes writerDone, and
// ListenToMessages waits on writerDone before it returns — so the handler goroutine,
// its read buffer and the per-IP limiter slot are held for the life of the process.
// Disabling the deadline is the operator's to choose, but it costs more than the flag's
// "0 disables" suggests, so it gets the same startup warning as the pairing above.
func WebSocketWriteTimeoutUnbounded(writeTimeout time.Duration) bool {
	return writeTimeout <= 0
}

const (
	DefaultMaxIdleTimeInSeconds       = int64(20 * 60) // 20 minutes of idle time will disconnect the websocket connection
	DefaultWebSocketKeepAliveInterval = 30 * time.Second
	DefaultWebSocketWriteTimeout      = 10 * time.Second

	WebSocketRateLimitHeader            = "x-router-websocket-rate-limit"
	WebSocketOpenConnectionsLimitHeader = "x-router-websocket-open-connections-limit"
)

type ConsumerWebsocketManager struct {
	websocketConn          *websocket.Conn
	rpcConsumerLogs        *metrics.RPCConsumerLogs
	cmdFlags               common.ConsumerCmdFlags
	refererMatchString     string
	chainId                string
	apiInterface           string
	connectionType         string
	refererData            *RefererData
	relaySender            RelaySender
	wsSubscriptionManager  WSSubscriptionManager
	WebsocketConnectionUID string
	headerRateLimit        uint64
	// failedRelay is how the listener answers a failed request, with frameOnly set.
	failedRelay failedRelayShape
}

type ConsumerWebsocketManagerOptions struct {
	WebsocketConn          *websocket.Conn
	RpcConsumerLogs        *metrics.RPCConsumerLogs
	RefererMatchString     string
	CmdFlags               common.ConsumerCmdFlags
	ChainID                string
	ApiInterface           string
	ConnectionType         string
	RefererData            *RefererData
	RelaySender            RelaySender
	WsSubscriptionManager  WSSubscriptionManager
	WebsocketConnectionUID string
	headerRateLimit        uint64
	// FailedRelay is how the listener's HTTP handler answers a failed request; its frames use the
	// same answers (MAG-4478).
	FailedRelay failedRelayShape
}

func NewConsumerWebsocketManager(options ConsumerWebsocketManagerOptions) *ConsumerWebsocketManager {
	failedRelay := options.FailedRelay
	failedRelay.frameOnly = true
	if failedRelay.routerReply == nil && failedRelay.errorBody == nil {
		// A caller that names no shape gets JSON-RPC's replies, so a failed frame never calls a nil
		// errorBody.
		failedRelay.routerReply = jsonRPCFailedRelayReply
	}
	cwm := &ConsumerWebsocketManager{
		websocketConn:          options.WebsocketConn,
		relaySender:            options.RelaySender,
		rpcConsumerLogs:        options.RpcConsumerLogs,
		cmdFlags:               options.CmdFlags,
		refererMatchString:     options.RefererMatchString,
		chainId:                options.ChainID,
		apiInterface:           options.ApiInterface,
		connectionType:         options.ConnectionType,
		refererData:            options.RefererData,
		wsSubscriptionManager:  options.WsSubscriptionManager,
		WebsocketConnectionUID: options.WebsocketConnectionUID,
		headerRateLimit:        options.headerRateLimit,
		failedRelay:            failedRelay,
	}
	return cwm
}

// failedFrame is the frame that answers a request that failed with err, and it writes the
// request's failure line. The answer is the one the listener's HTTP handler gives the same request
// (failedRelayReplyFor), without its status and headers, which a frame does not have. relayResult
// is nil for a request that failed before it was relayed. nil when the reply is empty, so no empty
// frame is sent.
func (cwm *ConsumerWebsocketManager) failedFrame(relayResult *common.RelayResult, err error, msgSeed string, request []byte, timeTaken time.Duration) []byte {
	failed := failedRelayReplyFor(relayResult, err, msgSeed, request, cwm.failedRelay, cwm.rpcConsumerLogs)
	// Every failed frame writes its failure line, the listener's own answers too (a parse error, a
	// path no collection serves), as the frame loop always has: unlike the HTTP handlers. A
	// batch the chain refuses is the client's request, not a failure, and writes none, as before
	// and as on POST.
	if !errors.Is(err, rpcInterfaceMessages.ErrJsonrpcBatchRefused) {
		cwm.rpcConsumerLogs.LogRequestAndResponse(cwm.apiInterface+" ws msg", true, "ws", cwm.websocketConn.LocalAddr().String(), cwm.frameForLog(request), loggedReply(string(failed.body)), msgSeed, timeTaken, err)
	}
	if len(failed.body) == 0 {
		return nil
	}
	return failed.body
}

// frameForLog is a request frame as its log lines print it: cut unless --debug-relays
// (relayBodyForLog). The frame loop builds it only for a line that is written.
func (cwm *ConsumerWebsocketManager) frameForLog(frame []byte) string {
	return relayBodyForLog(string(frame), cwm.cmdFlags.DebugRelays)
}

// The sentences a WebSocket client is answered with when its subscribe or its unsubscribe fails for
// a reason other than the router's own refusal (SubscriptionRefusedByRouter), and every time when
// errors are masked. The reason goes to the connection's log lines and to relay_end, under the
// request's GUID, which the answer carries.
const (
	webSocketSubscribeFailedMessage   = "could not start subscription"
	webSocketUnsubscribeFailedMessage = "upstream unsubscribe failed"
)

// webSocketSubscribeRateLimitedMessage is what a client whose subscribe an upstream turned away with
// 429 is told, after webSocketSubscribeFailedMessage: the router's sentence, with the status the
// upstream answered, so the client knows to back off. Nothing else from the upstream's answer goes in.
const webSocketSubscribeRateLimitedMessage = "the upstream is rate limiting subscriptions (HTTP status 429 Too Many Requests)"

// webSocketSubscribeFailureMessage is the text a WebSocket client is answered with when its
// subscribe could not start with err:
//   - a refusal the router made itself (SubscriptionRefusedByRouter) keeps the answer it always had,
//     the refusal's sentence after webSocketSubscribeFailedMessage, so the client learns what to
//     change;
//   - an upstream that turned the subscribe away with 429 (common.StatusCodeError429) is named as
//     rate limiting, in the router's words (webSocketSubscribeRateLimitedMessage);
//   - any other failure is answered with webSocketSubscribeFailedMessage alone: whatever the
//     endpoint or the transport said stays in the log and in relay_end.
//
// With errors masked, every failure is answered with webSocketSubscribeFailedMessage alone.
func webSocketSubscribeFailureMessage(err error) string {
	if webSocketFailureDetailMasked() {
		return webSocketSubscribeFailedMessage
	}
	if refusal, ok := routerSubscriptionRefusal(err); ok {
		return fmt.Sprintf("%s ErrMsg: %s", webSocketSubscribeFailedMessage, refusal)
	}
	if errors.Is(err, common.StatusCodeError429) {
		return fmt.Sprintf("%s ErrMsg: %s", webSocketSubscribeFailedMessage, webSocketSubscribeRateLimitedMessage)
	}
	return webSocketSubscribeFailedMessage
}

// webSocketUnsubscribeFailureMessage is webSocketSubscribeFailureMessage for an unsubscribe: the
// router's refusal as written, and webSocketUnsubscribeFailedMessage for anything else and for
// every failure when errors are masked.
func webSocketUnsubscribeFailureMessage(err error) string {
	if webSocketFailureDetailMasked() {
		return webSocketUnsubscribeFailedMessage
	}
	if refusal, ok := routerSubscriptionRefusal(err); ok {
		return refusal
	}
	return webSocketUnsubscribeFailedMessage
}

// webSocketFailureDetailMasked reports whether errors are masked (metrics.ReturnMaskedErrors), in
// which case a failed subscribe or unsubscribe is answered with the fixed sentence alone, never a
// refusal's detail.
func webSocketFailureDetailMasked() bool {
	return metrics.ReturnMaskedErrors != "false"
}

// routerSubscriptionRefusal is the sentence of a refusal the router made itself
// (SubscriptionRefusedByRouter), found anywhere in err's chain: only its own text, not the text of
// any error that wraps it.
func routerSubscriptionRefusal(err error) (string, bool) {
	var refused *SubscriptionRefusedByRouter
	if errors.As(err, &refused) {
		return refused.Error(), true
	}
	return "", false
}

// subscriptionFailureFrame is the frame that answers a subscribe or an unsubscribe that failed with
// err, and it writes the request's failure lines with err, as every failed frame does. The frame is
// the {"Error_Received": ...} envelope these requests have always been answered with, holding the
// request's GUID and clientMessage, a sentence the router wrote (webSocketSubscribeFailureMessage),
// which is the fixed sentence alone when errors are masked.
func (cwm *ConsumerWebsocketManager) subscriptionFailureFrame(err error, clientMessage, msgSeed, loggedRequest string, timeTaken time.Duration) []byte {
	cwm.rpcConsumerLogs.LogRequestAndResponse(cwm.apiInterface+" ws msg", true, "ws", cwm.websocketConn.LocalAddr().String(), loggedRequest, "", msgSeed, timeTaken, err)
	frame, marshalErr := json.Marshal(map[string]string{"Error_Received": cwm.rpcConsumerLogs.GetUniqueGuidResponseWithMessage(err, clientMessage, msgSeed)})
	if marshalErr != nil {
		utils.FormatError("failed marshalling the WebSocket subscription failure frame", marshalErr, utils.LogAttr("GUID", msgSeed))
		return nil
	}
	return frame
}

// handleRateLimitReached builds the reply to a frame refused by the rate limit. Like every other
// local reply it echoes the caller's id verbatim (coercing it to an int answered string ids, and
// numeric strings through Atoi on the quoted token, with id 0), and like them it goes through
// buildLocalReply: a batch gets one error per member that has an id, as an array, and a
// notification gets nothing, so the result can be empty. The template's own id (1) is never
// sent: a frame with no top-level id would otherwise be answered with an id the client may have
// given a different request.
func (cwm *ConsumerWebsocketManager) handleRateLimitReached(inpData []byte) ([]byte, error) {
	var marshalErr error
	reply := buildLocalReply(inpData, func(request []byte) []byte {
		bytesRateLimitError, err := common.MarshalJsonRPCErrorWithRequestID(common.JsonRpcRateLimitError, request)
		if err != nil {
			marshalErr = err
			return nil
		}
		return bytesRateLimitError
	})
	if marshalErr != nil {
		return []byte{}, utils.FormatError("failed marshalling jsonrpc rate limit error", marshalErr)
	}
	return reply, nil
}

// subscriptionReplyFormatter remembers the caller's request id and returns the formatter
// that restores it on what the router answers for the subscription: the subscribe reply,
// a method-not-found error, an unsubscribe acknowledgement. Every frame the subscription
// loop pushes goes through the same formatter, and a streamed notification comes out
// untouched: it has no top-level result or error, so there is nothing to restore an id
// into, and the formatter does not manufacture one. It used to, and every
// eth_subscription push carried an id that JSON-RPC 2.0 says a notification does not
// have (MAG-3597). A Tendermint event does carry a result, and keeps getting the
// caller's id restored as before.
func subscriptionReplyFormatter(apiInterface string, request []byte) func([]byte) []byte {
	inputFormatter, outputFormatter := cacheformat.FormatterForRelayRequestAndResponse(apiInterface)
	inputFormatter(request) // remembers the caller's id; the normalized request is not needed here
	return outputFormatter
}

// webSocketMsgWithType is one frame queued for the connection's writer goroutine.
type webSocketMsgWithType struct {
	messageType int
	msg         []byte
	// final marks the last frame of the connection: once it is on the wire the
	// writer tears the connection down itself instead of waiting for the peer to
	// act on it. Senders that decide a connection is over — the idle reaper — set
	// it, because they run on goroutines that must not touch the conn directly.
	final bool
}

// websocketFrameWriter is the slice of the connection the writer goroutine touches.
// *websocket.Conn satisfies it; tests hand in a fake whose writes fail on demand.
type websocketFrameWriter interface {
	WriteMessage(messageType int, data []byte) error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}

// runWebsocketWriter is the connection's single writer. Single-writer discipline
// guarantees WriteMessage is never called concurrently, which the underlying
// gorilla/fasthttp websocket library does not allow.
//
// It serves regular frames, the keep-alive ping and the server-shutdown close frame,
// and closes writerDone on its way out. A failed write ends it, and that used to leave every later
// enqueueWebsocketFrame caller blocked forever: the read loop's own error path sends a
// frame before it can return, so the handler never returned, and fasthttp kept the
// 128 KiB read buffer, the handler goroutine and the per-IP limiter slot for the life
// of the process (MAG-3722). Now a failed write also sets an immediate read deadline so
// the read loop wakes and the handler tears the connection down.
func runWebsocketWriter(ctx, webSocketCtx context.Context, conn websocketFrameWriter, frames <-chan webSocketMsgWithType, writerDone chan<- struct{}) {
	defer close(writerDone)

	// The keep-alive fires only after a full interval with nothing written: every
	// frame that goes out resets the ticker, so a busy connection is never pinged
	// and a quiet one is pinged exactly once per interval of silence, which is the
	// silence the proxy measures. A nil channel blocks forever, so a non-positive
	// interval disables the keep-alive without a second select arm.
	//
	// Deliberately unlike the upstream client in chainproxy/rpcclient/websocket.go,
	// which pings on its own cadence and drops the node when a pong is late: that
	// side owns a connection to a node the router chose, whereas the peer here is a
	// customer on whatever network they have. A late pong does not end a customer's
	// connection. A peer that vanished is still caught, by the TCP retransmission
	// timeout once the pings stop being acknowledged, and a peer that stopped
	// reading by the write deadline below.
	var keepAlive <-chan time.Time
	var keepAliveTicker *time.Ticker
	interval := GetWebSocketKeepAliveInterval()
	if interval > 0 {
		keepAliveTicker = time.NewTicker(interval)
		defer keepAliveTicker.Stop()
		keepAlive = keepAliveTicker.C
	}

	// writeFrame is the only way to the connection. The deadline keeps a stalled
	// client from blocking the goroutine forever, which would in turn stall the
	// handler waiting on writerDone.
	writeTimeout := GetWebSocketWriteTimeout()
	writeFrame := func(messageType int, data []byte) error {
		if writeTimeout > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		}
		err := conn.WriteMessage(messageType, data)
		if err == nil && keepAliveTicker != nil {
			keepAliveTicker.Reset(interval)
		}
		return err
	}

	for {
		select {
		case <-keepAlive:
			// Ping from inside the writer goroutine to keep the single-writer
			// discipline. A failed write means the connection is already gone:
			// unblock the read loop with an immediate read deadline, the same way
			// the shutdown branch below does, and leave the Close to the handler.
			if err := writeFrame(websocket.PingMessage, nil); err != nil {
				utils.FormatTrace("error writing keep-alive ping to the websocket", utils.LogAttr("err", err))
				_ = conn.SetReadDeadline(time.Now())
				return
			}
		case <-ctx.Done():
			// Server-wide shutdown — send a CloseGoingAway (1001) frame so the client can
			// distinguish an intentional shutdown from a crash, then unblock the read loop by
			// setting an immediate read deadline rather than Close()-ing the conn here.
			//
			// Close() from this goroutine raced gofiber's handler cleanup: it unblocks ReadMessage,
			// the handler returns, and gofiber recycles the Conn (fasthttp pooling) WHILE this
			// goroutine is still inside Close() — a use-after-recycle data race. SetReadDeadline
			// returns immediately (the read loop breaks on the resulting error) and lets the handler,
			// the conn's sole owner, do the single Close on return.
			_ = writeFrame(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutting down"))
			_ = conn.SetReadDeadline(time.Now())
			return
		case <-webSocketCtx.Done():
			utils.FormatTrace("websocket's context cancelled", utils.LogAttr("GUID", webSocketCtx))
			return
		case msg, ok := <-frames:
			if !ok {
				return
			}
			if err := writeFrame(msg.messageType, msg.msg); err != nil {
				utils.FormatTrace("error writing msg to the websocket", utils.LogAttr("err", err))
				_ = conn.SetReadDeadline(time.Now())
				return
			}
			if msg.final {
				// The sender has ended the connection and its frame is on the wire.
				// Tear down exactly as the shutdown branch does rather than waiting
				// for a peer that may never act on the close frame: the read loop
				// wakes on the deadline and the handler does the single Close.
				_ = conn.SetReadDeadline(time.Now())
				return
			}
		}
	}
}

// enqueueWebsocketFrame hands a frame to the writer goroutine, but gives up as soon as
// ctx (server shutdown) or webSocketCtx (per-connection cleanup) cancels or the writer
// is gone: a plain send would park the caller for good. It reports whether the writer
// took the frame.
func enqueueWebsocketFrame(ctx, webSocketCtx context.Context, writerDone <-chan struct{}, frames chan<- webSocketMsgWithType, msg webSocketMsgWithType) bool {
	select {
	case frames <- msg:
		return true
	case <-ctx.Done():
	case <-webSocketCtx.Done():
	case <-writerDone:
	}
	return false
}

func (cwm *ConsumerWebsocketManager) ListenToMessages(ctx context.Context) {
	// adding metrics for how many active connections we have.
	cwm.rpcConsumerLogs.SetWebSocketConnectionActive(cwm.chainId, cwm.apiInterface, true)
	defer cwm.rpcConsumerLogs.SetWebSocketConnectionActive(cwm.chainId, cwm.apiInterface, false)

	var (
		messageType int
		msg         []byte
		err         error
	)

	websocketConnWriteChan := make(chan webSocketMsgWithType)
	// Closed by the writer goroutine on its way out.
	writerDone := make(chan struct{})

	websocketConn := cwm.websocketConn
	logger := cwm.rpcConsumerLogs
	// gofiber/websocket copies the handshake headers onto the conn before the
	// upgrade; one value for every relay on this connection.
	origin := websocketConn.Headers(metrics.OriginHeaderKey)
	// The client's address as the per-client connection limit reads it, through a trusted
	// gateway's X-Forwarded-For and without a port: every subscribe carries it, and names the
	// client by it on every connection it opens (WithSubscriptionClientAddress).
	forwardedFor, _ := websocketConn.Locals(common.IP_FORWARDING_HEADER_NAME).(string)
	clientAddress := websocketClientAddress(websocketConn.RemoteAddr(), forwardedFor, GetWebSocketTrustedProxies())

	webSocketCtx, cancelWebSocketCtx := context.WithCancel(context.Background())
	guid := utils.GenerateUniqueIdentifier()
	guidString := strconv.FormatUint(guid, 10)
	webSocketCtx = utils.WithUniqueIdentifier(webSocketCtx, guid)
	webSocketCtx = utils.WithConnectionIdentifier(webSocketCtx, guid)
	utils.FormatDebug("consumer websocket manager started", utils.LogAttr("GUID", webSocketCtx))
	// What the connection's connection_end event reports. The read loop sets these four on its one
	// way out, as the read fails: what it sends the client after that says nothing about why the
	// connection ended. Every other goroutine records on endState.
	endState := &connectionEndState{start: time.Now()}
	connectionCustomer, _ := websocketConn.Locals(CustomerIDHeader).(string)
	var (
		readLoopEnded bool
		readErr       error
		shuttingDown  bool
		writeFailed   bool
	)
	defer func() {
		// The connection is over. Release every subscription this client still holds
		// right here, synchronously: reply channels close and the forwarder goroutines
		// below end now, not whenever a cancelled context happens to be noticed. dappID
		// and the remote address are per-connection, so this key matches every
		// subscribe the loop registered.
		if cwm.wsSubscriptionManager != nil {
			dappID, _ := websocketConn.Locals(CustomerIDHeader).(string)
			if err := cwm.wsSubscriptionManager.UnsubscribeAll(webSocketCtx, dappID, websocketConn.RemoteAddr().String(), cwm.WebsocketConnectionUID, nil); err != nil {
				utils.FormatDebug("error releasing subscriptions on websocket close", utils.LogAttr("err", err), utils.LogAttr("GUID", webSocketCtx))
			}
		}
		cancelWebSocketCtx() // In case there's a problem make sure to cancel the connection
		// gofiber recycles the connection the moment this handler returns, so wait
		// for the writer goroutine to stop touching it — otherwise a keep-alive ping
		// can land on a released conn. websocketWriteTimeout bounds the wait.
		<-writerDone
		utils.FormatDebug("consumer websocket manager stopped", utils.LogAttr("GUID", webSocketCtx))
		// This deferred function is the handler's one way out, a panic's too, which is what makes
		// the event exactly once.
		reason, code := connectionCloseOf(readLoopEnded, readErr, endState.routerClosed.Load(), shuttingDown, writeFailed)
		cwm.emitConnectionEnd(guid, connectionCustomer, endState, reason, code)
	}()

	sendWS := func(msg webSocketMsgWithType) bool {
		return enqueueWebsocketFrame(ctx, webSocketCtx, writerDone, websocketConnWriteChan, msg)
	}

	go runWebsocketWriter(ctx, webSocketCtx, connectionEndFrameWriter{websocketFrameWriter: cwm.websocketConn, state: endState}, websocketConnWriteChan, writerDone)

	// set up a routine to check for rate limits or idle time
	idleFor := atomic.Int64{}
	idleFor.Store(time.Now().Unix())
	requestsPerSecond := &atomic.Uint64{}
	// The rate-limit settings are process-wide flags set once at startup. Read them once here, in
	// the connection's own goroutine, so the checker below and the read loop work off one snapshot:
	// the checker used to read the globals itself, from a goroutine nothing waits for, which raced
	// any later write of them (a test that builds the root command registers the flags again).
	wsRateLimit := WebSocketRateLimit
	wsMaxIdle := GetMaxIdleTimeInSeconds()
	wsBanDuration := WebSocketBanDuration
	go func() {
		if wsRateLimit <= 0 && cwm.headerRateLimit <= 0 && wsMaxIdle <= 0 {
			return
		}
		ticker := time.NewTicker(time.Second) // rate limit per second.
		defer ticker.Stop()
		for {
			select {
			case <-webSocketCtx.Done():
				utils.FormatDebug("ctx done in time checker")
				return
			case <-ticker.C:
				if maxIdleTime := wsMaxIdle; maxIdleTime > 0 {
					utils.FormatDebug("checking idle time", utils.LogAttr("idleFor", idleFor.Load()), utils.LogAttr("maxIdleTime", maxIdleTime), utils.LogAttr("now", time.Now().Unix()))
					idleDuration := idleFor.Load() + maxIdleTime
					if time.Now().Unix() > idleDuration {
						// Route the idle-close frame through the single writer goroutine (sendWS), NOT a
						// direct WriteMessage: this goroutine is separate from the writer, and gofiber/
						// gorilla forbids concurrent writers — a direct write here raced the writer
						// goroutine's WriteMessage (data race).
						//
						// final tears the connection down once that frame is out rather than trusting
						// the client to close on it. A client that ignores it used to be reaped by the
						// proxy in front of the router, which closes a silent socket within ~2 minutes
						// and so woke the read loop for us; the keep-alive ping means the connection is
						// never silent, so that backstop is gone and nothing else would ever free the
						// handler goroutine, its read buffer or the per-IP limiter slot (MAG-3722).
						endState.closedByRouter(connectionCloseIdle, websocket.CloseNormalClosure)
						sendWS(webSocketMsgWithType{
							messageType: websocket.CloseMessage,
							msg:         websocket.FormatCloseMessage(websocket.CloseNormalClosure, fmt.Sprintf("Connection idle for too long, closing connection. Idle time: %d", idleDuration)),
							final:       true,
						})
						return
					}
				}
				if cwm.headerRateLimit > 0 || wsRateLimit > 0 {
					// check if rate limit reached, and ban is required
					currentRequestsPerSecondLoad := requestsPerSecond.Load()
					if wsBanDuration > 0 && (currentRequestsPerSecondLoad > cwm.headerRateLimit || currentRequestsPerSecondLoad > uint64(wsRateLimit)) {
						// wait the ban duration before resetting the store.
						select {
						case <-webSocketCtx.Done():
							return
						case <-time.After(wsBanDuration): // just continue
						}
					}
					requestsPerSecond.Store(0)
				}
			}
		}
	}()

	for {
		idleFor.Store(time.Now().Unix())
		startTime := time.Now()

		utils.FormatTrace("listening for new message from the websocket")

		if messageType, msg, err = websocketConn.ReadMessage(); err != nil {
			readLoopEnded, readErr, shuttingDown, writeFailed = true, err, ctx.Err() != nil, endState.writeFailed.Load()
			utils.FormatTrace("error reading msg from the websocket, probably websocket was closed by the user", utils.LogAttr("err", err))
			formatterMsg := logger.AnalyzeWebSocketErrorAndGetFormattedMessage(websocketConn.LocalAddr().String(), err, guidString, relayBodyForLog(string(msg), cwm.cmdFlags.DebugRelays), cwm.apiInterface, time.Since(startTime))
			if formatterMsg != nil {
				sendWS(webSocketMsgWithType{messageType: messageType, msg: formatterMsg})
			}
			break
		}
		endState.frames.Add(1)

		// Each frame is a relay of its own, with its own GUID: its log lines, its relay_end and the
		// error ID its client reads (Error_GUID) all carry it, so a connection's relays are told apart
		// and an error a client reports can be found. The connection's GUID stays on the context as
		// its connection identifier, and on the connection's own lines.
		frameGUID := utils.GenerateUniqueIdentifier()
		frameCtx := utils.WithUniqueIdentifier(webSocketCtx, frameGUID)
		msgSeed := strconv.FormatUint(frameGUID, 10)

		dappID, ok := websocketConn.Locals(CustomerIDHeader).(string)
		if !ok {
			// Log and remove the analyze
			formatterMsg := logger.AnalyzeWebSocketErrorAndGetFormattedMessage(websocketConn.LocalAddr().String(), nil, msgSeed, "Unable to extract dappID", cwm.apiInterface, time.Since(startTime))
			if formatterMsg != nil {
				sendWS(webSocketMsgWithType{messageType: messageType, msg: formatterMsg})
			}
		}

		metricsData := metrics.NewRelayAnalytics(dappID, cwm.chainId, cwm.apiInterface)
		metricsData.Origin = origin
		frameCtx = logger.BeginCustomerRequest(frameCtx, metricsData)

		// Check rate limit is met
		currentRequestsPerSecond := requestsPerSecond.Add(1)
		if (cwm.headerRateLimit > 0 && currentRequestsPerSecond > cwm.headerRateLimit) ||
			(wsRateLimit > 0 && currentRequestsPerSecond > uint64(wsRateLimit)) {
			endState.rateLimited.Add(1)
			logger.AddMetricForWebSocket(metricsData, common.RouterErrorRateLimited)
			rateLimitResponse, err := cwm.handleRateLimitReached(msg)
			if err == nil && len(rateLimitResponse) > 0 {
				sendWS(webSocketMsgWithType{messageType: messageType, msg: rateLimitResponse})
			}
			continue
		}

		userIp := websocketConn.RemoteAddr().String()

		if utils.IsDebugEnabled() {
			utils.FormatDebug("ws in <<<",
				utils.LogAttr("seed", msgSeed),
				utils.LogAttr("GUID", frameCtx),
				utils.LogAttr("msg", cwm.frameForLog(msg)),
				utils.LogAttr("dappID", dappID),
			)
		}

		// startTime is taken before the read blocks, so it counts the client's idle time too.
		parseStart := time.Now()
		protocolMessage, err := cwm.relaySender.ParseRelay(frameCtx, "", string(msg), cwm.connectionType, dappID, userIp, nil)
		if err != nil {
			utils.FormatDebug("ws manager could not parse message", utils.LogAttr("message", msg), utils.LogAttr("err", err))
			if reporter, ok := cwm.relaySender.(RelayRejectionReporter); ok {
				reporter.ReportRejectedRelay(frameCtx, parseStart, dappID, err)
			}
			logger.AddMetricForWebSocket(metricsData, err)
			// The same answer the POST handler gives the same request (failedFrame).
			if frame := cwm.failedFrame(nil, err, msgSeed, msg, time.Since(startTime)); frame != nil {
				sendWS(webSocketMsgWithType{messageType: messageType, msg: frame})
			}
			continue
		}

		// check whether it's a normal relay / unsubscribe / unsubscribe_all otherwise its a subscription flow.
		if !IsFunctionTagOfType(protocolMessage, spectypes.FUNCTION_TAG_SUBSCRIBE) {
			if IsFunctionTagOfType(protocolMessage, spectypes.FUNCTION_TAG_UNSUBSCRIBE) {
				subscriptionCtx := WithSubscriptionUpstream(frameCtx)
				responseData, err := cwm.wsSubscriptionManager.Unsubscribe(subscriptionCtx, protocolMessage, dappID, userIp, cwm.WebsocketConnectionUID, metricsData)
				cwm.reportSubscriptionRelay(subscriptionCtx, protocolMessage, parseStart, err)
				logger.AddMetricForWebSocket(metricsData, err)
				if err != nil {
					utils.FormatWarning("error unsubscribing from subscription", err, utils.LogAttr("GUID", frameCtx))
					if err == common.SubscriptionNotFoundError {
						// Echo the caller's id (JSON-RPC 2.0 §4.2) — the template's hardcoded
						// id is just a fallback for malformed requests with no id field.
						msgData, err := common.MarshalJsonRPCErrorWithRequestID(common.JsonRpcSubscriptionNotFoundError, msg)
						if err != nil {
							continue
						}
						sendWS(webSocketMsgWithType{messageType: messageType, msg: msgData})
					} else if frame := cwm.subscriptionFailureFrame(err, webSocketUnsubscribeFailureMessage(err), msgSeed, cwm.frameForLog(msg), time.Since(startTime)); frame != nil {
						// The client hears that the unsubscribe failed, under the request's GUID.
						sendWS(webSocketMsgWithType{messageType: messageType, msg: frame})
					}
				} else {
					if responseData == nil {
						// An implementation may report success with no payload, having no
						// synchronous ack frame from the node to forward. Synthesize a
						// §4.2-compliant reply so clients don't hang on recv() until they
						// time out (~15s). The
						// JSON-RPC envelope is safe here: ConsumerWebsocketManager is
						// only constructed by jsonRPC.go and tendermintRPC.go, both
						// JSON-RPC-shaped.
						responseData = buildUnsubscribeSuccessReply(msg)
						if responseData == nil {
							// A notification gets no reply (JSON-RPC 2.0 §4.1).
							continue
						}
						utils.FormatTrace("synthesized unsubscribe ack",
							utils.LogAttr("GUID", frameCtx),
							utils.LogAttr("dappID", dappID),
						)
					}
					// Forward the node's response directly to the end user - no transformation or wrapping.
					sendWS(webSocketMsgWithType{messageType: messageType, msg: responseData})
				}
				continue
			} else if IsFunctionTagOfType(protocolMessage, spectypes.FUNCTION_TAG_UNSUBSCRIBE_ALL) {
				subscriptionCtx := WithSubscriptionUpstream(frameCtx)
				err := cwm.wsSubscriptionManager.UnsubscribeAll(subscriptionCtx, dappID, userIp, cwm.WebsocketConnectionUID, metricsData)
				cwm.reportSubscriptionRelay(subscriptionCtx, protocolMessage, parseStart, err)
				logger.AddMetricForWebSocket(metricsData, err)
				// The manager tears this client's subscriptions down itself and hands back no
				// node frame, so the router answers, as the node would have (MAG-4064). A
				// failed teardown is answered too, under the same id, so the client waiting
				// on it unblocks. A notification gets no reply.
				reply := buildUnsubscribeAllSuccessReply(msg)
				if err != nil {
					utils.FormatWarning("error unsubscribing from all subscription", err, utils.LogAttr("GUID", frameCtx))
					reply = buildUnsubscribeAllErrorReply(msg)
				}
				if reply != nil {
					sendWS(webSocketMsgWithType{messageType: messageType, msg: reply})
				}
				continue
			} else {
				// Normal relay over websocket. (not subscription related)
				relayResult, err := cwm.relaySender.SendParsedRelay(frameCtx, metricsData, protocolMessage)
				if err != nil {
					// The node's own answer as is, or the router's error under the caller's id
					// (MAG-4478): the answer the POST handler gives the same request.
					if frame := cwm.failedFrame(relayResult, err, msgSeed, msg, time.Since(startTime)); frame != nil {
						sendWS(webSocketMsgWithType{messageType: messageType, msg: frame})
					}
				} else if relayResultReply := relayResult.GetReply(); relayResultReply != nil {
					// No need to verify signature since this is already happening inside the SendParsedRelay flow
					sendWS(webSocketMsgWithType{messageType: messageType, msg: relayResultReply.Data})
				} else {
					utils.FormatError("Relay result is nil over websocket normal request flow, should not happen", err, utils.LogAttr("messageType", messageType))
				}
				observeCustomerReply(metricsData, relayResult)
				// Emit the relay_usage event for every normal WS relay
				// (success or failure). The pre-existing flow `continue`d
				// before reaching AddMetricForWebSocket below, so normal WS
				// relays were silently dropped from the analytics pipeline.
				logger.AddMetricForWebSocket(metricsData, err)
				continue
			}
		}

		// Subscription flow
		outputFormatter := subscriptionReplyFormatter(protocolMessage.GetApiCollection().CollectionData.ApiInterface, protocolMessage.RelayPrivateData().Data)

		subscriptionCtx := WithSubscriptionClientAddress(WithSubscriptionUpstream(frameCtx), clientAddress)
		reply, subscriptionMsgsChan, err := cwm.wsSubscriptionManager.StartSubscription(subscriptionCtx, protocolMessage, dappID, userIp, cwm.WebsocketConnectionUID, metricsData)
		cwm.reportSubscriptionRelay(subscriptionCtx, protocolMessage, parseStart, err)
		// A subscribe never passes SendParsedRelay, which stamps these for a normal request.
		metricsData.ApiMethod = protocolMessage.GetApi().GetName()
		metricsData.ComputeUnits = protocolMessage.GetApi().ComputeUnits
		metricsData.Latency = time.Since(startTime).Milliseconds()
		if err != nil {
			// Every branch below ends in continue, so a failed subscribe is counted here; a
			// successful one is counted after its fields are snapshotted for the pushes.
			logger.AddMetricForWebSocket(metricsData, err)
			utils.FormatWarning("StartSubscription returned an error", err,
				utils.LogAttr("GUID", frameCtx),
				utils.LogAttr("dappID", dappID),
				utils.LogAttr("userIp", userIp),
				utils.LogAttr("params", protocolMessage.GetRPCMessage().GetParams()),
			)

			// Every subscribe that could not start is answered, under the request's GUID: the
			// router's own refusal with its sentence, anything else with a fixed one, its reason
			// kept for the log lines above and below and for relay_end
			// (webSocketSubscribeFailureMessage).
			if frame := cwm.subscriptionFailureFrame(utils.FormatError(webSocketSubscribeFailedMessage, err), webSocketSubscribeFailureMessage(err), msgSeed, cwm.frameForLog(msg), time.Since(startTime)); frame != nil {
				sendWS(webSocketMsgWithType{messageType: messageType, msg: frame})
			}
			continue
		}

		endState.subscriptions.Add(1)

		// Snapshot the populated RelayMetrics fields for per-delivery
		// emits. The start-of-subscription emit below races with the
		// per-message emits on the same pointer (AddMetricForWebSocket
		// mutates Success) — copy by value so each per-message
		// goroutine works on its own struct.
		subscriptionFields := *metricsData
		subscriptionFields.Customer = nil
		subscriptionFields.RequestKind = "notification"

		if subscriptionMsgsChan != nil { // if == nil, it means that we already have an active subscription running on this query
			// The pushes go out as the kind of frame the subscribe came as. Read here, in the read
			// loop's goroutine: messageType is the loop's own variable, which its next read writes.
			pushMessageType := messageType
			go func() {
				utils.FormatTrace("created go routine for new websocketSubMsgsChan",
					utils.LogAttr("GUID", frameCtx),
					utils.LogAttr("dappID", dappID),
					utils.LogAttr("userIp", userIp),
					utils.LogAttr("params", protocolMessage.GetRPCMessage().GetParams()),
				)

				for subscriptionMsgReply := range subscriptionMsgsChan {
					idleFor.Store(time.Now().Unix())
					if sendWS(webSocketMsgWithType{messageType: pushMessageType, msg: outputFormatter(subscriptionMsgReply.Data)}) {
						endState.pushes.Add(1)
					}
					// Per-delivery emission. The originating subscribe is
					// billed at the spec CU under its real method; each
					// pushed notification is its own operation charged at
					// the flat delivery default, so downstream billing is
					// plain SUM(cu) without subscription-specific rules.
					perMessage := subscriptionFields
					perMessage.Timestamp = time.Now()
					perMessage.ApiMethod = metrics.SubscriptionDeliveryMethod
					perMessage.ComputeUnits = metrics.DefaultSubscriptionDeliveryCU
					logger.AddMetricForWebSocket(&perMessage, nil)
				}

				utils.FormatTrace("subscriptionMsgsChan was closed",
					utils.LogAttr("GUID", frameCtx),
					utils.LogAttr("dappID", dappID),
					utils.LogAttr("userIp", userIp),
					utils.LogAttr("params", protocolMessage.GetRPCMessage().GetParams()),
				)

				// A client the manager dropped for not keeping up, whose subscription the router
				// lost and could not restore, or whose subscription's url left rotation and stayed
				// out (MAG-5868), is told the one way a WebSocket can tell it: its
				// socket closes with 1013 (try again later), so it reconnects and resubscribes
				// instead of waiting on a socket nothing will ever push to again. The frame goes
				// through the writer like any other, and the writer then tears the connection
				// down, so the deferred UnsubscribeAll ends the client's other subscriptions on it.
				// Any other end of a subscription leaves the socket open.
				if endErr := cwm.subscriptionEndError(dappID, userIp); subscriptionEndClosesSocket(endErr) {
					utils.FormatDebug("websocket subscription ended for a reason the client must hear, closing its connection",
						utils.LogAttr("GUID", frameCtx),
						utils.LogAttr("dappID", dappID),
						utils.LogAttr("userIp", userIp),
						utils.LogAttr("reason", endErr.Error()),
					)
					endState.closedByRouter(subscriptionEndClose(endErr), websocket.CloseTryAgainLater)
					sendWS(webSocketMsgWithType{
						messageType: websocket.CloseMessage,
						msg:         websocket.FormatCloseMessage(websocket.CloseTryAgainLater, endErr.Error()),
						final:       true,
					})
				}
			}()
		}

		logger.AddMetricForWebSocket(metricsData, err)

		if reply != nil {
			reply.Data = outputFormatter(reply.Data) // use that id for the reply

			sendWS(webSocketMsgWithType{messageType: messageType, msg: reply.Data})

			// A success is written at debug only (LogRequestAndResponse): the frame and the reply
			// are copied into strings for a line that is written.
			if utils.IsDebugEnabled() {
				logger.LogRequestAndResponse("jsonrpc ws msg", false, "ws", websocketConn.LocalAddr().String(), string(msg), string(reply.Data), msgSeed, time.Since(startTime), nil)
			}
		}
	}
}

// reportSubscriptionRelay hands a subscription request's outcome to the relay sender, when it records
// them (SubscriptionRelayReporter). Each subscribe, unsubscribe and unsubscribe-all frame calls it
// once, after the manager returns.
func (cwm *ConsumerWebsocketManager) reportSubscriptionRelay(ctx context.Context, protocolMessage ProtocolMessage, start time.Time, err error) {
	if reporter, ok := cwm.relaySender.(SubscriptionRelayReporter); ok {
		reporter.ReportSubscriptionRelay(ctx, protocolMessage, start, err)
	}
}

// subscriptionEndClosesSocket reports whether the reason a manager gave for ending a subscription
// is one the client must hear by its socket closing with 1013 (try again later): the client did not
// keep up with the pushes, the router lost the subscription and could not restore it (MAG-5022), or
// the router ended it because its url left rotation and stayed out (MAG-5868). Either way nothing
// the client should read will push on that subscription again, and the client reconnects and
// resubscribes. The set is closed on purpose: a reason the ingress does not know leaves the socket
// open, as before.
func subscriptionEndClosesSocket(endErr error) bool {
	return errors.Is(endErr, ErrSubscriptionClientTooSlow) || errors.Is(endErr, ErrSubscriptionUpstreamLost) ||
		errors.Is(endErr, ErrSubscriptionUpstreamLeftRotation)
}

// subscriptionEndError asks the subscription manager why it ended a subscription of this
// connection, when the manager reports that at all; nil for an ordinary end.
func (cwm *ConsumerWebsocketManager) subscriptionEndError(dappID, userIp string) error {
	reporter, ok := cwm.wsSubscriptionManager.(WSSubscriptionEndReporter)
	if !ok {
		return nil
	}
	return reporter.SubscriptionEndError(dappID, userIp, cwm.WebsocketConnectionUID)
}

// buildUnsubscribeSuccessReply synthesizes a JSON-RPC 2.0 success response for an
// eth_unsubscribe / unsubscribe that the consumer satisfied locally — provider
// relays do not surface an unsubscribe acknowledgement frame, so we fabricate
// one here rather than letting clients hang. id is substituted as raw JSON to
// preserve the caller's exact type (§4.2).
//
// result is hard-coded to `true`, matching EVM upstream conventions. Tendermint
// upstreams typically return `{}` here; we optimize for "client unblocks"
// rather than exact upstream parity.
func buildUnsubscribeSuccessReply(requestBytes []byte) []byte {
	return buildLocalSuccessReply(requestBytes, "true")
}

// buildUnsubscribeAllSuccessReply synthesizes the reply to an unsubscribe_all the
// router satisfied locally. Only the Tendermint spec tags a method UNSUBSCRIBE_ALL,
// and a Tendermint node answers it with an empty object, so result is `{}`.
func buildUnsubscribeAllSuccessReply(requestBytes []byte) []byte {
	return buildLocalSuccessReply(requestBytes, "{}")
}

// jsonRpcUnsubscribeAllFailedError answers an unsubscribe_all whose local teardown
// failed. Its id is a placeholder: buildUnsubscribeAllErrorReply sets the caller's.
var jsonRpcUnsubscribeAllFailedError = common.JsonRPCErrorMessage{
	JsonRPC: "2.0",
	Id:      1,
	Error: common.JsonRPCError{
		Code:    -32603,
		Message: "Internal error",
		Data:    "unsubscribe_all failed",
	},
}

// buildUnsubscribeAllErrorReply builds the JSON-RPC error for an unsubscribe_all whose
// teardown failed, carrying the caller's id so a client waiting on it unblocks.
func buildUnsubscribeAllErrorReply(requestBytes []byte) []byte {
	return buildLocalReply(requestBytes, func(request []byte) []byte {
		reply, err := common.MarshalJsonRPCErrorWithRequestID(jsonRpcUnsubscribeAllFailedError, request)
		if err != nil {
			return nil
		}
		return reply
	})
}

// buildLocalSuccessReply builds a JSON-RPC 2.0 success response carrying resultRaw,
// with the request's id substituted as raw JSON to keep its exact type (§4.2).
func buildLocalSuccessReply(requestBytes []byte, resultRaw string) []byte {
	return buildLocalReply(requestBytes, func(request []byte) []byte {
		return []byte(`{"jsonrpc":"2.0","id":` + gjson.GetBytes(request, "id").Raw + `,"result":` + resultRaw + `}`)
	})
}

// buildLocalReply answers a request the router handled itself, calling reply for each
// request object that has an id. One without an id is a notification and gets no reply
// (JSON-RPC 2.0 §4.1), so for it this returns nil and the caller must send nothing. A
// batch is answered with an array (§6), or nil when none of its members has an id. The
// parser tags only a one-element batch as an unsubscribe: a longer one matches no
// single method.
func buildLocalReply(requestBytes []byte, reply func(request []byte) []byte) []byte {
	request := gjson.ParseBytes(requestBytes)
	if !request.IsArray() {
		if !request.Get("id").Exists() {
			return nil
		}
		return reply(requestBytes)
	}
	var replies [][]byte
	request.ForEach(func(_, member gjson.Result) bool {
		if member.Get("id").Exists() {
			if memberReply := reply([]byte(member.Raw)); memberReply != nil {
				replies = append(replies, memberReply)
			}
		}
		return true
	})
	if len(replies) == 0 {
		return nil
	}
	return append(append([]byte{'['}, bytes.Join(replies, []byte{','})...), ']')
}
