package common

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http/httptrace"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/credentials"
)

// UpstreamConnStage is a step of opening a connection to a provider.
type UpstreamConnStage string

const (
	// UpstreamConnStageDial is the name lookup and the TCP connect.
	UpstreamConnStageDial UpstreamConnStage = "dial"
	// UpstreamConnStageTLS is the TLS handshake.
	UpstreamConnStageTLS UpstreamConnStage = "tls"
	// UpstreamConnStageHandshake is what the protocol needs before its first request on an open
	// connection: the WebSocket upgrade, or gRPC's HTTP/2 preface.
	UpstreamConnStageHandshake UpstreamConnStage = "handshake"
)

// UpstreamConnObserver is told about the connections the router opens to one provider entry over one
// transport. Its methods are called from the goroutine that dials, which can outlive the request that
// asked for the connection, so they must be safe for concurrent use at any time.
type UpstreamConnObserver interface {
	// StageDone reports a dial or TLS handshake that succeeded and how long it took.
	StageDone(stage UpstreamConnStage, took time.Duration)
	// StageFailed reports a step the provider's side failed. A step the router cancelled is not one.
	StageFailed(stage UpstreamConnStage)
	// Opened reports a connection that is up, its TLS handshake done where the url uses TLS.
	Opened()
	// RequestSent reports an HTTP request that got its connection: one it waited for (reused false),
	// or one that was already open.
	RequestSent(reused bool)
}

// upstreamConnFailed says whether err is a failure of the connection, not a step the router gave up
// on: a caller that went away says nothing about the provider, while a deadline that passed means
// the provider took too long.
func upstreamConnFailed(err error) bool {
	return err != nil && !errors.Is(err, context.Canceled)
}

// upstreamConnTrace watches one request's connection, or one WebSocket dial. It is the request's
// context, so the hooks below and ObservedDial find it with no allocation but its own.
//
// net/http dials on a goroutine of its own, under a context that keeps this one's values and not its
// cancellation, so a dial reports here after its request has ended, and completes even then.
type upstreamConnTrace struct {
	context.Context
	observer UpstreamConnObserver
	secure   bool
	hooks    httptrace.ClientTrace
	// tlsStart is when the handshake now running started, in nanoseconds since base; 0 for none.
	base     time.Time
	tlsStart atomic.Int64
	// opened says the connection came up, so that what failed after it was the protocol's handshake.
	opened atomic.Bool
}

type upstreamConnTraceKey struct{}

func (t *upstreamConnTrace) Value(key any) any {
	if key == (upstreamConnTraceKey{}) {
		return t
	}
	return t.Context.Value(key)
}

func newUpstreamConnTrace(ctx context.Context, observer UpstreamConnObserver, secure bool) *upstreamConnTrace {
	trace := &upstreamConnTrace{Context: ctx, observer: observer, secure: secure}
	if secure {
		trace.base = time.Now()
		trace.hooks.TLSHandshakeStart = trace.tlsHandshakeStart
		trace.hooks.TLSHandshakeDone = trace.tlsHandshakeDone
	}
	return trace
}

func (t *upstreamConnTrace) tlsHandshakeStart() {
	t.tlsStart.Store(max(int64(time.Since(t.base)), 1))
}

// tlsHandshakeDone pairs with the last start. net/http can run two dials for one request, when it
// sends the request again on another connection; a handshake whose start the other one took is
// counted and not timed.
func (t *upstreamConnTrace) tlsHandshakeDone(_ tls.ConnectionState, err error) {
	started := t.tlsStart.Swap(0)
	if err != nil {
		if upstreamConnFailed(err) {
			t.observer.StageFailed(UpstreamConnStageTLS)
		}
		return
	}
	if started != 0 {
		t.observer.StageDone(UpstreamConnStageTLS, time.Since(t.base)-time.Duration(started))
	}
	t.connOpened()
}

func (t *upstreamConnTrace) connOpened() {
	t.opened.Store(true)
	t.observer.Opened()
}

// WithHTTPConnTrace returns the context to send an HTTP request under so that observer is told about
// its connection. secure says the url is https. The transport must dial through ObservedDial, as the
// shared one does. A nil observer returns ctx.
func WithHTTPConnTrace(ctx context.Context, observer UpstreamConnObserver, secure bool) context.Context {
	if observer == nil {
		return ctx
	}
	trace := newUpstreamConnTrace(ctx, observer, secure)
	trace.hooks.GotConn = func(info httptrace.GotConnInfo) { observer.RequestSent(info.Reused) }
	return httptrace.WithClientTrace(trace, &trace.hooks)
}

// DialFunc is net.Dialer.DialContext's signature.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// ObservedDial is dial, reporting each call to the observer its context carries. It changes nothing
// about the dial, and a context that carries none costs one lookup.
func ObservedDial(dial DialFunc) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		trace, observed := ctx.Value(upstreamConnTraceKey{}).(*upstreamConnTrace)
		if !observed {
			return dial(ctx, network, address)
		}
		start := time.Now()
		conn, err := dial(ctx, network, address)
		if err != nil {
			if upstreamConnFailed(err) {
				trace.observer.StageFailed(UpstreamConnStageDial)
			}
			return conn, err
		}
		trace.observer.StageDone(UpstreamConnStageDial, time.Since(start))
		if !trace.secure {
			trace.connOpened()
		}
		return conn, nil
	}
}

type upstreamConnObserverKey struct{}

// WithUpstreamConnObserver returns ctx carrying the observer of a WebSocket client dialed under it.
// The client keeps the observer for its own reconnects. A nil observer returns ctx.
func WithUpstreamConnObserver(ctx context.Context, observer UpstreamConnObserver) context.Context {
	if observer == nil {
		return ctx
	}
	return context.WithValue(ctx, upstreamConnObserverKey{}, observer)
}

// UpstreamConnObserverFrom is the observer WithUpstreamConnObserver put on ctx, or nil.
func UpstreamConnObserverFrom(ctx context.Context) UpstreamConnObserver {
	observer, _ := ctx.Value(upstreamConnObserverKey{}).(UpstreamConnObserver)
	return observer
}

// TraceWebSocketDial returns the context to make one WebSocket dial under, and what to call with the
// dial's error. The dialer must dial through ObservedDial. A nil observer returns ctx and a no-op.
func TraceWebSocketDial(ctx context.Context, observer UpstreamConnObserver, secure bool) (context.Context, func(error)) {
	if observer == nil {
		return ctx, func(error) {}
	}
	trace := newUpstreamConnTrace(ctx, observer, secure)
	return httptrace.WithClientTrace(trace, &trace.hooks), func(err error) {
		// The dial and the TLS handshake report their own failures.
		if trace.opened.Load() && upstreamConnFailed(err) {
			observer.StageFailed(UpstreamConnStageHandshake)
		}
	}
}

// GRPCDialTrace watches the connections of one gRPC channel: the first, which the router dials, and
// each one grpc-go opens after it when the channel reconnects. A nil trace watches nothing.
//
// It watches through the channel's transport credentials, which see every connection once its TCP
// connect is done. A custom dialer would see the connect too, and would take the channel off the
// proxy the environment names. So a reconnect whose TCP connect fails is not reported.
type GRPCDialTrace struct {
	observer UpstreamConnObserver
	start    time.Time
	// reached says a connection got as far as the handshake, and tlsFailed that its TLS failed.
	reached   atomic.Bool
	tlsFailed atomic.Bool
}

// TraceGRPCDial starts watching a channel about to be dialed. A nil observer returns nil.
func TraceGRPCDial(observer UpstreamConnObserver) *GRPCDialTrace {
	if observer == nil {
		return nil
	}
	return &GRPCDialTrace{observer: observer, start: time.Now()}
}

// Credentials is creds, reporting the connections they are used on.
func (t *GRPCDialTrace) Credentials(creds credentials.TransportCredentials) credentials.TransportCredentials {
	if t == nil {
		return creds
	}
	return &observedGRPCCredentials{TransportCredentials: creds, trace: t}
}

// Done reports how the router's own dial of the channel ended.
func (t *GRPCDialTrace) Done(err error) {
	if t == nil || !upstreamConnFailed(err) {
		return
	}
	switch {
	case !t.reached.Load():
		t.observer.StageFailed(UpstreamConnStageDial)
	case !t.tlsFailed.Load():
		t.observer.StageFailed(UpstreamConnStageHandshake)
	}
}

type observedGRPCCredentials struct {
	credentials.TransportCredentials
	trace *GRPCDialTrace
}

func (c *observedGRPCCredentials) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	start := time.Now()
	// Only the first connection's dial has a start the router knows.
	if !c.trace.reached.Swap(true) {
		c.trace.observer.StageDone(UpstreamConnStageDial, start.Sub(c.trace.start))
	}
	conn, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, rawConn)
	secure := c.Info().SecurityProtocol == "tls"
	if err != nil {
		if secure && upstreamConnFailed(err) {
			c.trace.tlsFailed.Store(true)
			c.trace.observer.StageFailed(UpstreamConnStageTLS)
		}
		return conn, info, err
	}
	if secure {
		c.trace.observer.StageDone(UpstreamConnStageTLS, time.Since(start))
	}
	c.trace.observer.Opened()
	return conn, info, nil
}

func (c *observedGRPCCredentials) Clone() credentials.TransportCredentials {
	return &observedGRPCCredentials{TransportCredentials: c.TransportCredentials.Clone(), trace: c.trace}
}
