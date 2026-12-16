package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// routerShutdownFields is the event's allowlist: every field docs/ROUTER-SHUTDOWN-EVENT.md lists
// and the three the logger adds. A field outside it fails every test that reads an event.
var routerShutdownFields = []string{
	"cause", "drain_completed", "drain_deadline_ms", "drain_ms", "event", "exit_code", "level",
	"message", "panic_type", "relays_after_drain", "relays_at_stop", "schema", "signal", "subscriptions_after_drain",
	"subscriptions_at_stop", "time", "uptime_ms", "websockets_after_drain", "websockets_at_stop",
}

// routerShutdownDrainFields are the fields a stop that drained writes and a fatal stop does not.
var routerShutdownDrainFields = []string{
	"drain_completed", "drain_deadline_ms", "drain_ms", "relays_after_drain", "relays_at_stop",
	"subscriptions_after_drain", "subscriptions_at_stop", "websockets_after_drain", "websockets_at_stop",
}

// routerShutdownEvents parses the router_shutdown lines among lines, checking each against the
// allowlist.
func routerShutdownEvents(t *testing.T, lines [][]byte) []map[string]any {
	t.Helper()
	var events []map[string]any
	for _, line := range lines {
		if !bytes.Contains(line, []byte(`"event":"router_shutdown"`)) {
			continue
		}
		var event map[string]any
		require.NoError(t, json.Unmarshal(line, &event), string(line))
		t.Logf("router_shutdown: %s", bytes.TrimSpace(line))
		fields := make([]string, 0, len(event))
		for field := range event {
			fields = append(fields, field)
		}
		sort.Strings(fields)
		for _, field := range fields {
			require.Contains(t, routerShutdownFields, field, "a field outside the event's allowlist")
		}
		require.Equal(t, "router_shutdown", event["message"])
		require.Equal(t, "info", event["level"])
		require.Equal(t, float64(1), event["schema"])
		events = append(events, event)
	}
	return events
}

// captureRouterShutdown turns on the in-memory log sink, which LogEvent writes to like the others,
// and returns a reader for the one router_shutdown written since.
func captureRouterShutdown(t *testing.T) func() map[string]any {
	t.Helper()
	utils.EnableDebugLogBuffer(200000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	return func() map[string]any {
		events := routerShutdownEvents(t, utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 200000))
		require.Len(t, events, 1, "exactly one router_shutdown per stop")
		return events[0]
	}
}

// signalledContext is the serve context as notifyStopSignals leaves it once sig arrived.
func signalledContext(sig os.Signal) context.Context {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(stopSignal{signal: sig})
	return ctx
}

const routerShutdownChildEnv = "ROUTER_SHUTDOWN_CHILD"

// runRouterShutdownChild runs test in a child process in mode and returns its stderr and exit code.
func runRouterShutdownChild(t *testing.T, test, mode string) (stderr []byte, exitCode int) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$")
	cmd.Env = append(os.Environ(), routerShutdownChildEnv+"="+mode)
	var out bytes.Buffer
	cmd.Stderr = &out
	err := cmd.Run()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return out.Bytes(), exitErr.ExitCode()
	}
	require.NoError(t, err, "stderr: %s", out.String())
	return out.Bytes(), 0
}

const routerShutdownConfigEnv = "ROUTER_SHUTDOWN_CONFIG"

// routerShutdownChild is the child's side: a router at --log-level warn with JSON lines, as RunE
// sets it up, stopped by mode. It exits the process the moment the stop returns, so a line not yet
// written by then is lost.
func routerShutdownChild(mode string) {
	utils.JsonFormat = true
	utils.SetGlobalLoggingLevel("warn")
	if mode == "command" {
		// The router command itself, on a config file it cannot parse: RunE sets up the event.
		cmd := CreateRPCSmartRouterCobraCommand()
		cmd.SetArgs([]string{os.Getenv(routerShutdownConfigEnv), "--log-format", "json"})
		_ = cmd.Execute()
		os.Exit(5)
	}
	if mode == "command-panic" {
		// The router command itself, panicking on its own goroutine: the stderr sink panics on the
		// command's first line, with a value whose text is routerShutdownPanicText. The command runs
		// on a goroutine of its own, as the router's main does, outside the test's recover.
		utils.SetGlobalLoggingLevel("info")
		utils.SetStdLogger(zerolog.New(panicOnLine{line: common.ProcessStartLogText}).With().Timestamp().Logger())
		cmd := CreateRPCSmartRouterCobraCommand()
		cmd.SetArgs([]string{os.Getenv(routerShutdownConfigEnv), "--log-format", "json"})
		done := make(chan struct{})
		go func() {
			_ = cmd.Execute()
			close(done)
		}()
		<-done
		os.Exit(5)
	}
	report := newRouterShutdownReport(time.Now())
	report.writeBeforeFatalLine()
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		os.Exit(3)
	}
	send := func(sig os.Signal) {
		if self.Signal(sig) != nil {
			os.Exit(3)
		}
	}
	switch mode {
	case "SIGTERM", "SIGINT":
		ctx, stopSignals := notifyStopSignals(context.Background())
		send(map[string]os.Signal{"SIGTERM": syscall.SIGTERM, "SIGINT": syscall.SIGINT}[mode])
		report.stopOnSignal(ctx, stopSignals, &RPCSmartRouter{}, time.Second)
		os.Exit(0)
	case "second-signal-in-drain":
		// A listener's drain sends the second SIGTERM and holds the stop until the deadline.
		ctx, stopSignals := notifyStopSignals(context.Background())
		send(syscall.SIGTERM)
		router := &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{
			"ETH1-jsonrpc": {chainListener: heldDrainListener{draining: func() { send(syscall.SIGTERM) }}},
		}}
		report.stopOnSignal(ctx, stopSignals, router, time.Second)
		os.Exit(0)
	case "second-signal-in-closes":
		// The usage sink's close sends the second SIGTERM and holds the stop for two seconds.
		ctx, stopSignals := notifyStopSignals(context.Background())
		send(syscall.SIGTERM)
		report.stopOnSignal(ctx, stopSignals, &RPCSmartRouter{usageSink: closingSink{closing: func() {
			send(syscall.SIGTERM)
			time.Sleep(2 * time.Second)
		}}}, time.Second)
		os.Exit(0)
	case "fatal-in-closes":
		report.stopOnSignal(signalledContext(syscall.SIGTERM), func() {}, &RPCSmartRouter{usageSink: closingSink{closing: func() {
			utils.FormatFatal("router_shutdown test: a fatal line", nil)
		}}}, time.Second)
		os.Exit(0)
	case "fatal":
		utils.FormatFatal("router_shutdown test: a fatal line", nil)
	}
	os.Exit(4)
}

// A stop signal sent to the process: the router drains, the event is on stderr before the process
// exits, at --log-level warn, and names the signal.
func TestRouterShutdown_SignalIsWrittenBeforeExit(t *testing.T) {
	if mode := os.Getenv(routerShutdownChildEnv); mode != "" {
		routerShutdownChild(mode)
	}
	for _, sig := range []string{"SIGTERM", "SIGINT"} {
		t.Run(sig, func(t *testing.T) {
			stderr, exitCode := runRouterShutdownChild(t, "TestRouterShutdown_SignalIsWrittenBeforeExit", sig)
			require.Equal(t, 0, exitCode, "stderr: %s", stderr)
			events := routerShutdownEvents(t, bytes.Split(stderr, []byte("\n")))
			require.Len(t, events, 1, "exactly one router_shutdown on stderr: %s", stderr)
			event := events[0]
			require.Equal(t, "signal", event["cause"])
			require.Equal(t, sig, event["signal"])
			require.Equal(t, float64(0), event["exit_code"])
			require.Equal(t, true, event["drain_completed"])
			require.Equal(t, float64(1000), event["drain_deadline_ms"])
			for _, field := range routerShutdownDrainFields {
				require.Contains(t, event, field)
			}
		})
	}
}

// A FATAL line: the event precedes it on stderr, names the fatal stop, and carries no drain.
func TestRouterShutdown_FatalLineWritesTheEvent(t *testing.T) {
	if mode := os.Getenv(routerShutdownChildEnv); mode != "" {
		routerShutdownChild(mode)
	}
	stderr, exitCode := runRouterShutdownChild(t, "TestRouterShutdown_FatalLineWritesTheEvent", "fatal")
	require.Equal(t, 1, exitCode, "stderr: %s", stderr)
	fatalAt := bytes.Index(stderr, []byte("router_shutdown test: a fatal line"))
	eventAt := bytes.Index(stderr, []byte(`"event":"router_shutdown"`))
	require.GreaterOrEqual(t, eventAt, 0, "no event: %s", stderr)
	require.Greater(t, fatalAt, eventAt, "the event precedes the fatal line: %s", stderr)
	events := routerShutdownEvents(t, bytes.Split(stderr, []byte("\n")))
	require.Len(t, events, 1)
	require.Equal(t, "fatal_error", events[0]["cause"])
	require.Equal(t, float64(1), events[0]["exit_code"])
	require.NotContains(t, events[0], "signal")
	for _, field := range routerShutdownDrainFields {
		require.NotContains(t, events[0], field, "a fatal stop does not drain")
	}
}

// heldDrainListener is a listener whose Shutdown runs draining and returns at the drain's deadline.
type heldDrainListener struct {
	chainlib.ChainListener
	draining func()
}

func (l heldDrainListener) Shutdown(ctx context.Context) error {
	l.draining()
	<-ctx.Done()
	return ctx.Err()
}

// A second SIGTERM during the drain ends the process at once, with no event.
func TestRouterShutdown_SecondSignalEndsTheDrain(t *testing.T) {
	if mode := os.Getenv(routerShutdownChildEnv); mode != "" {
		routerShutdownChild(mode)
	}
	stderr, exitCode := runRouterShutdownChild(t, "TestRouterShutdown_SecondSignalEndsTheDrain", "second-signal-in-drain")
	require.Equal(t, -1, exitCode, "the second signal kills the process: %s", stderr)
	require.Empty(t, routerShutdownEvents(t, bytes.Split(stderr, []byte("\n"))))
}

// closingSink is a usage sink whose Close runs closing: what a stop meets in the last of the closes
// after its drain.
type closingSink struct {
	metrics.NoopUsageSink
	closing func()
}

func (s closingSink) Close() { s.closing() }

// A usage sink's close that does not return, as a flush to a collector that does not answer: the
// event is written by the time the close begins, so a process killed during it has written the
// line. The stop that then returns writes no second one.
func TestRouterShutdown_WrittenBeforeTheClosesAfterTheDrain(t *testing.T) {
	read := captureRouterShutdown(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	router := &RPCSmartRouter{usageSink: closingSink{closing: func() {
		close(entered)
		<-release
	}}}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		newRouterShutdownReport(time.Now()).stopOnSignal(signalledContext(syscall.SIGTERM), func() {}, router, time.Second)
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the usage sink's close never began")
	}

	event := read()
	require.Equal(t, "signal", event["cause"])
	require.Equal(t, "SIGTERM", event["signal"])
	require.Equal(t, true, event["drain_completed"])
	for _, field := range routerShutdownDrainFields {
		require.Contains(t, event, field)
	}

	releaseOnce.Do(func() { close(release) })
	<-stopped
	read()
}

// A process that ends during the closes after the drain, of a second signal, a FATAL line or a
// panic, has written the drain's event and writes no other.
func TestRouterShutdown_EndingInTheClosesWritesNothingMore(t *testing.T) {
	if mode := os.Getenv(routerShutdownChildEnv); mode != "" {
		routerShutdownChild(mode)
	}
	const test = "TestRouterShutdown_EndingInTheClosesWritesNothingMore"
	t.Run("second signal", func(t *testing.T) {
		stderr, exitCode := runRouterShutdownChild(t, test, "second-signal-in-closes")
		require.Equal(t, -1, exitCode, "the second signal kills the process: %s", stderr)
		events := routerShutdownEvents(t, bytes.Split(stderr, []byte("\n")))
		require.Len(t, events, 1, "stderr: %s", stderr)
		require.Equal(t, "signal", events[0]["cause"])
	})
	t.Run("fatal line", func(t *testing.T) {
		stderr, exitCode := runRouterShutdownChild(t, test, "fatal-in-closes")
		require.Equal(t, 1, exitCode, "stderr: %s", stderr)
		events := routerShutdownEvents(t, bytes.Split(stderr, []byte("\n")))
		require.Len(t, events, 1, "stderr: %s", stderr)
		require.Equal(t, "signal", events[0]["cause"])
		require.Equal(t, float64(0), events[0]["exit_code"], "the event is the drain's, written before the line")
		fatalAt := bytes.Index(stderr, []byte("router_shutdown test: a fatal line"))
		require.Greater(t, fatalAt, bytes.Index(stderr, []byte(`"event":"router_shutdown"`)), "the event precedes the fatal line: %s", stderr)
	})
	t.Run("panic", func(t *testing.T) {
		read := captureRouterShutdown(t)
		report := newRouterShutdownReport(time.Now())
		router := &RPCSmartRouter{usageSink: closingSink{closing: func() { panic("in the closes") }}}
		require.PanicsWithValue(t, "in the closes", func() {
			defer report.writeOnPanic()
			report.stopOnSignal(signalledContext(syscall.SIGTERM), func() {}, router, time.Second)
		})
		require.Equal(t, "signal", read()["cause"])
	})
}

// The router command writes the event before a FATAL line: here the one for a config file it cannot
// parse.
func TestRouterShutdown_CommandWritesTheEventOnAFatalLine(t *testing.T) {
	if mode := os.Getenv(routerShutdownChildEnv); mode != "" {
		routerShutdownChild(mode)
	}
	config := t.TempDir() + "/router.yml"
	require.NoError(t, os.WriteFile(config, []byte("endpoints: [\n  - : :\n"), 0o600))
	t.Setenv(routerShutdownConfigEnv, config)
	stderr, exitCode := runRouterShutdownChild(t, "TestRouterShutdown_CommandWritesTheEventOnAFatalLine", "command")
	require.Equal(t, 1, exitCode, "stderr: %s", stderr)
	require.Contains(t, string(stderr), "could not load config file")
	events := routerShutdownEvents(t, bytes.Split(stderr, []byte("\n")))
	require.Len(t, events, 1, "stderr: %s", stderr)
	require.Equal(t, "fatal_error", events[0]["cause"])
}

// routerShutdownPanicText is the text of the value the command-panic child panics with.
const routerShutdownPanicText = "https://node.invalid/key-in-the-path"

// panicOnLine writes to stderr and panics on the line that holds line.
type panicOnLine struct {
	line string
}

func (p panicOnLine) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte(p.line)) {
		panic(errors.New(routerShutdownPanicText))
	}
	return os.Stderr.Write(b)
}

// A panic on the router command's goroutine writes the event with the panic value's type and not
// its text, and the process still exits 2 with Go's own panic and stack trace on stderr.
func TestRouterShutdown_CommandWritesTheEventOnAPanic(t *testing.T) {
	if mode := os.Getenv(routerShutdownChildEnv); mode != "" {
		routerShutdownChild(mode)
	}
	t.Setenv(routerShutdownConfigEnv, t.TempDir()+"/router.yml")
	stderr, exitCode := runRouterShutdownChild(t, "TestRouterShutdown_CommandWritesTheEventOnAPanic", "command-panic")
	require.Equal(t, 2, exitCode, "stderr: %s", stderr)
	events := routerShutdownEvents(t, bytes.Split(stderr, []byte("\n")))
	require.Len(t, events, 1, "stderr: %s", stderr)
	event := events[0]
	require.Equal(t, "panic", event["cause"])
	require.Equal(t, "*errors.errorString", event["panic_type"])
	require.Equal(t, float64(2), event["exit_code"])
	require.NotContains(t, event, "signal")
	for _, field := range routerShutdownDrainFields {
		require.NotContains(t, event, field, "a panic does not drain")
	}
	for _, line := range bytes.Split(stderr, []byte("\n")) {
		if bytes.Contains(line, []byte(`"event":"router_shutdown"`)) {
			require.NotContains(t, string(line), routerShutdownPanicText, "the event carries the panic's type, not its text")
		}
	}
	panicAt := bytes.Index(stderr, []byte("panic: "+routerShutdownPanicText))
	require.Greater(t, panicAt, bytes.Index(stderr, []byte(`"event":"router_shutdown"`)), "the event precedes Go's panic: %s", stderr)
	require.Contains(t, string(stderr), "rpcsmartrouter.panicOnLine.Write", "the stack trace is the panic's own")
	require.Contains(t, string(stderr), "rpcsmartrouter.CreateRPCSmartRouterCobraCommand.func", "the panic is on RunE's goroutine")
}

// A panic after a signal stop wrote its event writes nothing more, and still panics.
func TestRouterShutdown_PanicAfterTheStopWritesNothingMore(t *testing.T) {
	read := captureRouterShutdown(t)
	report := newRouterShutdownReport(time.Now())
	report.stopOnSignal(signalledContext(syscall.SIGTERM), func() {}, &RPCSmartRouter{}, time.Second)
	require.PanicsWithValue(t, "after the stop", func() {
		defer report.writeOnPanic()
		panic("after the stop")
	})
	require.Equal(t, "signal", read()["cause"])
}

// routerShutdownListener serves manager behind a real JSON-RPC listener until the test ends, and
// returns the listener and its address. Its serve context is not cancelled by a stop, so a client
// connection stays open through the drain.
func routerShutdownListener(t *testing.T, manager chainlib.WSSubscriptionManager) (chainlib.ChainListener, string) {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	t.Cleanup(cancelServe)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: "jsonrpc", HealthCheckPath: common.DEFAULT_HEALTH_PATH}
	listener := chainlib.NewJrpcChainListener(serveCtx, endpoint, &routerRelaySender{parse: parseIngressSubscribe}, nil, logs, nil, manager)
	go listener.Serve(serveCtx, common.ConsumerCmdFlags{})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	return listener, listener.GetListeningAddress()
}

func dialRouterShutdownListener(t *testing.T, addr string) *websocket.Conn {
	t.Helper()
	client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// routerWithTwoSubscribers is a router with one listener, on which two clients hold their sockets and
// one shared subscription through a drain, and the manager that serves the subscription.
func routerWithTwoSubscribers(t *testing.T) (*RPCSmartRouter, *DirectWSSubscriptionManager) {
	t.Helper()
	srv := newMockSubscriptionServer()
	srv.messageInterval = time.Hour
	t.Cleanup(srv.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: srv.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	listener, addr := routerShutdownListener(t, manager)
	for id := 1; id <= 2; id++ {
		subscribeOverSocket(t, dialRouterShutdownListener(t, addr), id, "newHeads")
	}
	require.Equal(t, int64(2), manager.clientSubscriptionCount(), "two clients on one upstream subscription")
	return &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{
		"ETH1-jsonrpc": {chainListener: listener, wsSubscriptionManager: manager},
	}}, manager
}

// Stop reports the drain before it closes the upstream connections: the subscriptions the report
// counts are still attached when it is made, and released when Stop returns.
func TestRouterShutdown_DrainIsReportedBeforeTheUpstreamCloses(t *testing.T) {
	router, manager := routerWithTwoSubscribers(t)
	reports, attached := 0, int64(-1)
	var reported routerDrain
	router.Stop(300*time.Millisecond, func(drain routerDrain) {
		reports++
		reported, attached = drain, manager.clientSubscriptionCount()
	})
	require.Equal(t, 1, reports)
	require.Equal(t, int64(2), attached, "the upstream closes follow the report")
	require.Equal(t, int64(2), reported.afterDrain.subscriptions)
	require.False(t, reported.completed)
	require.Equal(t, int64(0), manager.clientSubscriptionCount(), "the stop released the subscriptions after the report")
}

// A drain that runs out its deadline: two clients hold their sockets and one shared subscription
// through it. The event reports the deadline missed and what was still open at both reads; the
// subscriptions are read before the manager's Close releases them.
func TestRouterShutdown_DrainMissesItsDeadline(t *testing.T) {
	router, manager := routerWithTwoSubscribers(t)
	read := captureRouterShutdown(t)
	const deadline = 300 * time.Millisecond
	newRouterShutdownReport(time.Now()).stopOnSignal(signalledContext(syscall.SIGINT), func() {}, router, deadline)

	event := read()
	require.Equal(t, "signal", event["cause"])
	require.Equal(t, "SIGINT", event["signal"])
	require.Equal(t, false, event["drain_completed"])
	require.Equal(t, float64(deadline.Milliseconds()), event["drain_deadline_ms"])
	require.GreaterOrEqual(t, event["drain_ms"], float64(deadline.Milliseconds()))
	require.Equal(t, float64(2), event["websockets_at_stop"])
	require.Equal(t, float64(2), event["websockets_after_drain"])
	require.Equal(t, float64(2), event["subscriptions_at_stop"])
	require.Equal(t, float64(2), event["subscriptions_after_drain"])
	require.Equal(t, float64(0), event["relays_at_stop"])
	require.Equal(t, float64(0), event["relays_after_drain"])
	require.Equal(t, int64(0), manager.clientSubscriptionCount(), "the stop released the subscriptions after the read")
}

// slowCloseSink is a usage sink whose Close takes the given time, as an OTLP flush can.
type slowCloseSink struct {
	metrics.NoopUsageSink
	closeTakes time.Duration
}

func (s slowCloseSink) Close() { time.Sleep(s.closeTakes) }

// A drain that finishes in time while the closes after it outlast the deadline: the drain is
// reported complete and its duration is the drain's alone. A context that ended without a signal
// is reported as cancelled.
func TestRouterShutdown_DrainCompletesBeforeTheClosesAfterIt(t *testing.T) {
	listener, _ := routerShutdownListener(t, NewNoOpWSSubscriptionManager("ETH1", "jsonrpc"))
	const deadline = 200 * time.Millisecond
	router := &RPCSmartRouter{
		rpcServers: map[string]*RPCSmartRouterServer{"ETH1-jsonrpc": {chainListener: listener}},
		usageSink:  slowCloseSink{closeTakes: 2 * deadline},
	}
	read := captureRouterShutdown(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	newRouterShutdownReport(time.Now().Add(-time.Minute)).stopOnSignal(ctx, func() {}, router, deadline)

	event := read()
	require.Equal(t, "cancelled", event["cause"])
	require.NotContains(t, event, "signal")
	require.Equal(t, true, event["drain_completed"])
	require.Less(t, event["drain_ms"], float64(deadline.Milliseconds()))
	require.GreaterOrEqual(t, event["uptime_ms"], float64(time.Minute.Milliseconds()))
	for _, field := range []string{"relays", "websockets", "subscriptions"} {
		require.Equal(t, float64(0), event[field+"_at_stop"])
		require.Equal(t, float64(0), event[field+"_after_drain"])
	}
}

// The serve context's cause is a context.Canceled, as signal.NotifyContext's is.
func TestRouterShutdown_SignalCauseIsCanceled(t *testing.T) {
	require.ErrorIs(t, context.Cause(signalledContext(syscall.SIGTERM)), context.Canceled)
}

// A FATAL line during a drain writes the event; the drain's own is then not written.
func TestRouterShutdown_WrittenOnce(t *testing.T) {
	read := captureRouterShutdown(t)
	report := newRouterShutdownReport(time.Now())
	report.write(&routerShutdown{cause: routerShutdownFatal, exitCode: 1})
	report.stopOnSignal(signalledContext(syscall.SIGTERM), func() {}, &RPCSmartRouter{}, time.Second)
	require.Equal(t, "fatal_error", read()["cause"])
}

// heldEventWriter is a stderr sink that keeps each router_shutdown line it is given and drops every
// other line. It holds the first router_shutdown line's write until release closes: entered closes
// as that write begins, written once the line is kept.
type heldEventWriter struct {
	entered, release, written chan struct{}
	enteredOnce, writtenOnce  sync.Once
	mu                        sync.Mutex
	lines                     [][]byte
}

func (w *heldEventWriter) Write(b []byte) (int, error) {
	if !bytes.Contains(b, []byte(`"event":"router_shutdown"`)) {
		return len(b), nil
	}
	w.enteredOnce.Do(func() { close(w.entered) })
	<-w.release
	w.mu.Lock()
	w.lines = append(w.lines, bytes.Clone(b))
	w.mu.Unlock()
	w.writtenOnce.Do(func() { close(w.written) })
	return len(b), nil
}

// waitingInWrite reports whether a goroutine waits inside routerShutdownReport.write, other than the
// one whose line heldEventWriter holds: a second writer, waiting for the first one's line.
func waitingInWrite() bool {
	buf := make([]byte, 1<<16)
	n := runtime.Stack(buf, true)
	for n == len(buf) {
		buf = make([]byte, 2*len(buf))
		n = runtime.Stack(buf, true)
	}
	for _, stack := range bytes.Split(buf[:n], []byte("\n\n")) {
		header, _, _ := bytes.Cut(stack, []byte("\n"))
		if bytes.Contains(stack, []byte(".(*routerShutdownReport).write(")) &&
			!bytes.Contains(stack, []byte(".(*heldEventWriter).Write(")) &&
			!bytes.Contains(header, []byte("[running]")) && !bytes.Contains(header, []byte("[runnable]")) {
			return true
		}
	}
	return false
}

// A FATAL line on another goroutine while the drain's event is being written: its write waits until
// the drain's line is out, and writes none, so the FATAL line that ends the process after it cannot
// cut the event off. The sink holds the drain's line until the second write is seen waiting.
func TestRouterShutdown_SecondWriteWaitsForTheFirstLine(t *testing.T) {
	sink := &heldEventWriter{entered: make(chan struct{}), release: make(chan struct{}), written: make(chan struct{})}
	t.Cleanup(utils.SetStdLogger(zerolog.New(sink)))
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(sink.release) }) }
	t.Cleanup(release)
	report := newRouterShutdownReport(time.Now())

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		report.stopOnSignal(signalledContext(syscall.SIGTERM), func() {}, &RPCSmartRouter{}, time.Second)
	}()
	select {
	case <-sink.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the drain's event was never written")
	}

	fatalReturned := make(chan struct{})
	var lineOutAtReturn bool
	go func() {
		defer close(fatalReturned)
		report.write(&routerShutdown{cause: routerShutdownFatal, exitCode: 1})
		select {
		case <-sink.written:
			lineOutAtReturn = true
		default:
		}
	}()
	require.Eventually(t, waitingInWrite, 10*time.Second, time.Millisecond, "the second write waits for the first one's line")
	release()
	for _, done := range []chan struct{}{drained, fatalReturned} {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("a write did not return once the line was out")
		}
	}

	require.True(t, lineOutAtReturn, "the second write returned before the first one's line was out")
	sink.mu.Lock()
	lines := sink.lines
	sink.mu.Unlock()
	require.Len(t, lines, 1, "exactly one router_shutdown line")
	require.True(t, bytes.HasSuffix(lines[0], []byte("\n")), "the line is whole: %s", lines[0])
	events := routerShutdownEvents(t, lines)
	require.Len(t, events, 1)
	require.Equal(t, "signal", events[0]["cause"], "the line is the drain's")
	require.Equal(t, float64(0), events[0]["exit_code"])
	for _, field := range routerShutdownDrainFields {
		require.Contains(t, events[0], field)
	}
}

// The listener's count of open WebSocket connections moves with what its Shutdown waits for: up on
// an upgrade, down when the connection ends and when an upgrade is refused.
func TestRouterShutdown_CountsWebSocketConnections(t *testing.T) {
	listener, addr := routerShutdownListener(t, NewNoOpWSSubscriptionManager("ETH1", "jsonrpc"))
	router := &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{"ETH1-jsonrpc": {chainListener: listener}}}
	websockets := func() int64 { return router.openWork().websockets }

	client := dialRouterShutdownListener(t, addr)
	require.Eventually(t, func() bool { return websockets() == 1 }, 3*time.Second, 5*time.Millisecond)
	require.NoError(t, client.Close())
	require.Eventually(t, func() bool { return websockets() == 0 }, 3*time.Second, 5*time.Millisecond)

	// An upgrade the WebSocket handshake refuses: the version is one the server does not speak.
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("GET /ws HTTP/1.1\r\nHost: " + addr + "\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 7\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"))
	require.NoError(t, err)
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	status := make([]byte, 12)
	_, err = conn.Read(status)
	require.NoError(t, err)
	require.NotContains(t, string(status), "101", "the upgrade is refused")
	require.Equal(t, int64(0), websockets(), "a refused upgrade is not an open connection")
}

// The open relays are the client relays inside SendParsedRelay, across every endpoint.
func TestRouterShutdown_CountsOpenRelays(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	arrived := make(chan struct{}, 1)
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x10"}`))
	}))
	defer upstream.Close()
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider("alice", []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))
	server := &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}
	router := &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{"ETH1-jsonrpc": server, "other": {}}}

	body := []byte(`{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)
	chainMessage, err := chainParser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(ctx, http.MethodPost, "", body, 0, spectypes.LATEST_BLOCK, spectypes.APIInterfaceJsonRPC,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4")

	require.Equal(t, int64(0), router.openWork().relays)
	done := make(chan struct{})
	go func() {
		defer close(done)
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_, _ = server.SendParsedRelay(callCtx, nil, protocolMessage)
	}()
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the relay never reached the upstream")
	}
	require.Equal(t, int64(1), router.openWork().relays, "a relay waiting on its upstream is open")
	releaseOnce.Do(func() { close(release) })
	<-done
	require.Equal(t, int64(0), router.openWork().relays, "a relay that returned is not")
}

// Each manager counts client subscriptions: every client attached to each upstream subscription.
func TestRouterShutdown_CountsClientSubscriptions(t *testing.T) {
	sender := func() *common.SafeChannelSender[*pairingtypes.RelayReply] { return nil }
	dwsm := &DirectWSSubscriptionManager{activeSubscriptions: map[string]*directActiveSubscription{
		"newHeads": {connectedClients: map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{"a": sender(), "b": sender()}},
		"logs":     {connectedClients: map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{"a": sender()}},
	}}
	dgm := &DirectGRPCSubscriptionManager{activeSubscriptions: map[string]*grpcActiveSubscription{
		"blocks": {connectedClients: map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{"c": sender()}},
		"ended":  {},
	}}
	router := &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{
		"ETH1-jsonrpc": {wsSubscriptionManager: dwsm},
		"ETH1-grpc":    {grpcSubscriptionManager: dgm},
		"ETH1-rest":    {wsSubscriptionManager: NewNoOpWSSubscriptionManager("ETH1", "rest")},
	}}
	require.Equal(t, int64(4), router.openWork().subscriptions)
}
