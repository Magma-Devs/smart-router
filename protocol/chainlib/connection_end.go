package chainlib

import (
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	fasthttpws "github.com/fasthttp/websocket"
	"github.com/gofiber/websocket/v2"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// connection_end is the one line written when a client's WebSocket connection ends, on every exit
// path and at every log level. docs/CONNECTION-END-EVENT.md is its contract: readers parse it by
// schema, so a change they would have to know about bumps connectionEndSchema and the document
// together.
const (
	connectionEndEvent  = "connection_end"
	connectionEndSchema = 2
)

// Why the connection ended.
const (
	// The client sent a close frame, or its socket ended or was reset without one (close_code 1006).
	connectionCloseClient = "client_closed"
	// Nothing crossed the connection for the idle limit; the router closed it with 1000.
	connectionCloseIdle = "idle_timeout"
	// The router is shutting down; it closed the connection with 1001.
	connectionCloseShutdown = "router_shutdown"
	// The client did not keep up with a subscription's pushes; the router closed it with 1013.
	connectionCloseClientTooSlow = "client_too_slow"
	// The router lost a subscription and could not restore it; it closed the connection with 1013.
	connectionCloseSubscriptionLost = "subscription_lost"
	// The router ended a subscription whose url left rotation and stayed out; it closed the
	// connection with 1013 (MAG-5868).
	connectionCloseSubscriptionLeftRotation = "subscription_left_rotation"
	// A frame could not be written to the client within the write deadline, or at all.
	connectionCloseWriteFailed = "write_failed"
	// The read failed for any other reason: a frame over the size limit, a protocol violation.
	connectionCloseReadError = "read_error"
	// The connection's handler ended without its read loop ending: a panic.
	connectionCloseRouterError = "router_error"
)

// connectionEndCustomerLimit caps customer, which is what the caller sent, as relay_end caps it.
const connectionEndCustomerLimit = 128

// routerClose is a close the router decided on: why, and the close code it sends.
type routerClose struct {
	reason string
	code   int
}

// connectionEndState is what a connection's goroutines record for its connection_end: the read
// loop, the idle reaper, each subscription's forwarder and the writer. Counters are atomic because
// those goroutines run at once.
type connectionEndState struct {
	start         time.Time
	frames        atomic.Uint64
	rateLimited   atomic.Uint64
	subscriptions atomic.Uint64
	pushes        atomic.Uint64
	// routerClosed is the first close the router decided on; later ones lose, since one close
	// frame ends the connection.
	routerClosed atomic.Pointer[routerClose]
	// writeFailed is set by the writer when a frame could not be written.
	writeFailed atomic.Bool
}

// closedByRouter records a close the router decided on, unless one is recorded already.
func (s *connectionEndState) closedByRouter(reason string, code int) {
	s.routerClosed.CompareAndSwap(nil, &routerClose{reason: reason, code: code})
}

// subscriptionEndClose is the close_reason of a subscription's end the client hears by its socket
// closing (subscriptionEndClosesSocket).
func subscriptionEndClose(endErr error) string {
	switch {
	case errors.Is(endErr, ErrSubscriptionClientTooSlow):
		return connectionCloseClientTooSlow
	case errors.Is(endErr, ErrSubscriptionUpstreamLeftRotation):
		return connectionCloseSubscriptionLeftRotation
	default:
		return connectionCloseSubscriptionLost
	}
}

// connectionEndFrameWriter is the connection as the writer goroutine sees it, recording a failed
// write for connection_end.
type connectionEndFrameWriter struct {
	websocketFrameWriter
	state *connectionEndState
}

func (w connectionEndFrameWriter) WriteMessage(messageType int, data []byte) error {
	err := w.websocketFrameWriter.WriteMessage(messageType, data)
	if err != nil {
		w.state.writeFailed.Store(true)
	}
	return err
}

// connectionCloseOf names why a connection ended and the code of the close frame that ended it,
// 0 for none. The first rule that applies wins; docs/CONNECTION-END-EVENT.md lists them in this
// order. readLoopEnded is false when the handler is leaving without its read loop having ended.
func connectionCloseOf(readLoopEnded bool, readErr error, routerClosed *routerClose, shuttingDown, writeFailed bool) (reason string, code int) {
	if !readLoopEnded {
		return connectionCloseRouterError, 0
	}
	if routerClosed != nil {
		return routerClosed.reason, routerClosed.code
	}
	if shuttingDown {
		return connectionCloseShutdown, websocket.CloseGoingAway
	}
	var closeErr *fasthttpws.CloseError
	if errors.As(readErr, &closeErr) {
		return connectionCloseClient, closeErr.Code
	}
	if clientSocketReset(readErr) {
		return connectionCloseClient, websocket.CloseAbnormalClosure
	}
	if writeFailed || replyWriteFailed(readErr) {
		return connectionCloseWriteFailed, 0
	}
	return connectionCloseReadError, 0
}

// clientSocketReset reports whether the read failed because the client's socket was reset, which
// the kernel reports as an error where a socket that ends gives the end of the stream. Only the
// read's own failure counts: the library answers a ping from inside the read, and returns that
// write's failure as the read's error too.
func clientSocketReset(readErr error) bool {
	var opErr *net.OpError
	return errors.As(readErr, &opErr) && opErr.Op == "read" && errors.Is(opErr.Err, syscall.ECONNRESET)
}

// replyWriteFailed reports whether the read ended with a write's failure. The library answers a
// client's ping from inside the read, and when that reply cannot be written, to a client that is
// gone, the read returns the write's error.
func replyWriteFailed(readErr error) bool {
	var opErr *net.OpError
	return errors.As(readErr, &opErr) && opErr.Op == "write"
}

// connectionEnd is the event's fields. Every one is the router's own: an id it made, the listener's
// chain and interface, a name from a fixed list, a count. customer is what the caller sent, cleaned
// as relay_end cleans it. No address, header, payload or url is among them.
type connectionEnd struct {
	connection    string
	customer      string
	chain         string
	apiInterface  string
	closeReason   string
	closeCode     int
	duration      time.Duration
	frames        uint64
	rateLimited   uint64
	subscriptions uint64
	pushes        uint64
}

func (e *connectionEnd) MarshalZerologObject(event *zerolog.Event) {
	event.Str("event", connectionEndEvent).
		Int("schema", connectionEndSchema).
		Str("connection", e.connection)
	if e.customer != "" {
		event.Str("customer", e.customer)
	}
	event.Str("chain", e.chain).
		Str("api_interface", e.apiInterface).
		Str("close_reason", e.closeReason)
	if e.closeCode != 0 {
		event.Int("close_code", e.closeCode)
	}
	event.Int64("duration_ms", e.duration.Milliseconds()).
		Uint64("frames", e.frames).
		Uint64("rate_limited", e.rateLimited).
		Uint64("subscriptions", e.subscriptions).
		Uint64("pushes", e.pushes)
}

// connectionEndCustomer is the customer id as customer: none for the id the listeners default to
// when the customer-id header is absent, as on relay_end.
func connectionEndCustomer(dappID string) string {
	if dappID == "" || dappID == metrics.CustomerNone {
		return ""
	}
	return utils.EventCallerText(dappID, connectionEndCustomerLimit)
}

// emitConnectionEnd writes the connection's connection_end event.
func (cwm *ConsumerWebsocketManager) emitConnectionEnd(guid uint64, dappID string, state *connectionEndState, reason string, code int) {
	utils.LogEvent(connectionEndEvent, &connectionEnd{
		connection:    strconv.FormatUint(guid, 10),
		customer:      connectionEndCustomer(dappID),
		chain:         cwm.chainId,
		apiInterface:  cwm.apiInterface,
		closeReason:   reason,
		closeCode:     code,
		duration:      time.Since(state.start),
		frames:        state.frames.Load(),
		rateLimited:   state.rateLimited.Load(),
		subscriptions: state.subscriptions.Load(),
		pushes:        state.pushes.Load(),
	})
}
