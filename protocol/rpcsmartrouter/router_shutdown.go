package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// router_shutdown is the one line the router writes when it stops, at every log level.
// docs/ROUTER-SHUTDOWN-EVENT.md is its contract: readers parse it by schema, so a change they
// would have to know about bumps routerShutdownSchema and the document together.
const (
	routerShutdownEvent  = "router_shutdown"
	routerShutdownSchema = 1
)

// Why the router stopped.
const (
	// A SIGTERM or SIGINT ended the serve context; the router drained and the command returned.
	routerShutdownSignal = "signal"
	// The serve context ended without a signal; the router drained and the command returned.
	routerShutdownCancelled = "cancelled"
	// A FATAL line ended the process; nothing drained.
	routerShutdownFatal = "fatal_error"
	// A panic reached the router command's goroutine; nothing drained.
	routerShutdownPanic = "panic"
)

// panicExitCode is the code Go exits with on a panic nothing recovers.
const panicExitCode = 2

// openWork is what the router is serving at one moment: client relays in SendParsedRelay, client
// WebSocket connections its listeners' Shutdown waits for, and client subscriptions (WebSocket
// subscriptions and gRPC streams) its subscription managers serve.
type openWork struct {
	relays        int64
	websockets    int64
	subscriptions int64
}

// openWebSocketCounter is the listener that serves WebSocket connections (chainlib's wsListenerBase).
type openWebSocketCounter interface {
	OpenWebSocketConnections() int64
}

// openWork sums every endpoint's open work.
func (rpsr *RPCSmartRouter) openWork() openWork {
	var work openWork
	for _, server := range rpsr.rpcServers {
		work.relays += server.openRelays.Load()
		if counter, ok := server.chainListener.(openWebSocketCounter); ok {
			work.websockets += counter.OpenWebSocketConnections()
		}
		if dwsm, ok := server.wsSubscriptionManager.(*DirectWSSubscriptionManager); ok {
			work.subscriptions += dwsm.clientSubscriptionCount()
		}
		if server.grpcSubscriptionManager != nil {
			work.subscriptions += server.grpcSubscriptionManager.clientSubscriptionCount()
		}
	}
	return work
}

// clientSubscriptionCount is the number of client subscriptions the manager serves: the clients
// attached to each of its upstream subscriptions, counted once per subscription they hold.
func (dwsm *DirectWSSubscriptionManager) clientSubscriptionCount() int64 {
	dwsm.lock.RLock()
	defer dwsm.lock.RUnlock()
	var count int64
	for _, sub := range dwsm.activeSubscriptions {
		count += int64(len(sub.connectedClients))
	}
	return count
}

// clientSubscriptionCount is the number of client streams the manager serves: the clients attached
// to each of its upstream streams. dgm.lock is the outer lock of the pair, so each stream's own lock
// is taken inside it.
func (dgm *DirectGRPCSubscriptionManager) clientSubscriptionCount() int64 {
	dgm.lock.RLock()
	defer dgm.lock.RUnlock()
	var count int64
	for _, sub := range dgm.activeSubscriptions {
		sub.lock.RLock()
		count += int64(len(sub.connectedClients))
		sub.lock.RUnlock()
	}
	return count
}

// routerDrain is what Stop reports of its client-facing drain.
type routerDrain struct {
	deadline   time.Duration // --shutdown-grace-period
	completed  bool          // every listener's drain returned before the deadline
	duration   time.Duration // from the drain's start to every listener's drain returning
	atStop     openWork      // read as Stop begins
	afterDrain openWork      // read as the drain ends, before the upstream connections close
}

// routerShutdown is the event's fields. Every one is the router's own: a name from a fixed list, a
// Go type name, a duration, a count. drain is nil for a stop that did not drain.
type routerShutdown struct {
	cause     string
	signal    string
	panicType string
	exitCode  int
	uptime    time.Duration
	drain     *routerDrain
}

func (e *routerShutdown) MarshalZerologObject(event *zerolog.Event) {
	event.Str("event", routerShutdownEvent).
		Int("schema", routerShutdownSchema).
		Str("cause", e.cause)
	if e.signal != "" {
		event.Str("signal", e.signal)
	}
	if e.panicType != "" {
		event.Str("panic_type", e.panicType)
	}
	event.Int("exit_code", e.exitCode).
		Int64("uptime_ms", e.uptime.Milliseconds())
	if e.drain == nil {
		return
	}
	event.Int64("drain_deadline_ms", e.drain.deadline.Milliseconds()).
		Bool("drain_completed", e.drain.completed).
		Int64("drain_ms", e.drain.duration.Milliseconds()).
		Int64("relays_at_stop", e.drain.atStop.relays).
		Int64("websockets_at_stop", e.drain.atStop.websockets).
		Int64("subscriptions_at_stop", e.drain.atStop.subscriptions).
		Int64("relays_after_drain", e.drain.afterDrain.relays).
		Int64("websockets_after_drain", e.drain.afterDrain.websockets).
		Int64("subscriptions_after_drain", e.drain.afterDrain.subscriptions)
}

// routerShutdownReport writes one router's router_shutdown, once: a FATAL line during the drain
// writes it, and the drain's own is then not written; a FATAL line or a panic during the closes
// after the drain follows the drain's, and writes none.
type routerShutdownReport struct {
	started time.Time
	once    sync.Once
}

func newRouterShutdownReport(started time.Time) *routerShutdownReport {
	return &routerShutdownReport{started: started}
}

// write writes the event unless one is written already. LogEvent writes each sink synchronously,
// so the line is out when it returns. A caller that comes while another's line is being written
// returns once that line is out, and writes none: a FATAL line on another goroutine during the
// drain's write ends the process only after the drain's line is whole.
func (r *routerShutdownReport) write(event *routerShutdown) {
	r.once.Do(func() {
		event.uptime = time.Since(r.started)
		utils.LogEvent(routerShutdownEvent, event)
	})
}

// stopOnSignal waits for ctx to end and stops router, writing the event as the drain ends: the
// closes after it can outlast the time the process has left, and a SIGKILL writes nothing.
// stopSignals ends the signal subscription first, so a second SIGINT or SIGTERM ends the process at
// once: without the event during the drain, after it during the closes.
func (r *routerShutdownReport) stopOnSignal(ctx context.Context, stopSignals context.CancelFunc, router *RPCSmartRouter, gracePeriod time.Duration) {
	<-ctx.Done()
	event := &routerShutdown{cause: routerShutdownCancelled}
	var received stopSignal
	if errors.As(context.Cause(ctx), &received) {
		event.cause, event.signal = routerShutdownSignal, signalName(received.signal)
	}
	stopSignals()
	router.Stop(gracePeriod, func(drain routerDrain) {
		event.drain = &drain
		r.write(event)
	})
}

// writeBeforeFatalLine makes a FATAL line write the event first; the line then ends the process
// with exit code 1. restore puts back what ran before a FATAL line until then.
func (r *routerShutdownReport) writeBeforeFatalLine() (restore func()) {
	return utils.SetBeforeFatalLine(func() {
		r.write(&routerShutdown{cause: routerShutdownFatal, exitCode: 1})
	})
}

// writeOnPanic writes the event for a panic that reaches the router command's goroutine, with the
// panic value's type and never its text, then panics again with the same value: the stack trace
// and the exit code stay Go's own. RunE defers it first; recover works only in the deferred call.
func (r *routerShutdownReport) writeOnPanic() {
	recovered := recover()
	if recovered == nil {
		return
	}
	r.write(&routerShutdown{cause: routerShutdownPanic, panicType: fmt.Sprintf("%T", recovered), exitCode: panicExitCode})
	panic(recovered)
}

// stopSignal is the cause of the serve context a stop signal ends.
type stopSignal struct {
	signal os.Signal
}

func (s stopSignal) Error() string { return s.signal.String() + " signal received" }

// Is matches context.Canceled, as the cause signal.NotifyContext sets does.
func (s stopSignal) Is(target error) bool { return target == context.Canceled }

// notifyStopSignals returns a context that ends on SIGINT or SIGTERM with that signal as its cause
// (signal.NotifyContext's cause carries only the signal's description). stop ends the
// subscription and the context.
func notifyStopSignals(parent context.Context) (ctx context.Context, stop context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	received := make(chan os.Signal, 1)
	signal.Notify(received, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case s := <-received:
			cancel(stopSignal{signal: s})
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		signal.Stop(received)
		cancel(nil)
	}
}

// signalName is the name router_shutdown writes for a stop signal.
func signalName(s os.Signal) string {
	switch s {
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGINT:
		return "SIGINT"
	}
	return "unknown"
}
