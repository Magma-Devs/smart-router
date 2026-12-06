package chainlib

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// atLogLevel runs the rest of the test at level, then puts back the debug level and the stderr sink
// the test binary had.
func atLogLevel(t *testing.T, level string) {
	t.Helper()
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	utils.SetGlobalLoggingLevel(level)
	t.Cleanup(func() {
		utils.SetGlobalLoggingLevel("debug")
		restore()
	})
}

// At warn, the level the router's chart runs at, a listener writes no request line and builds no
// cut body for one; the failure line, at error, still carries the body cut as the request line
// would carry it.
func TestListeners_FailureLineCarriesTheCutBodyAtWarn(t *testing.T) {
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	atLogLevel(t, "warn")

	body, cut := longBodyWithRunesAtTheCuts()
	newJsonRPC := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
		return NewJrpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, nil, nil)
	}
	newRest := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
		return NewRestChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger)
	}
	newTendermint := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
		return NewTendermintRpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, nil, nil)
	}
	newGraphQL := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
		return NewGraphQLChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger)
	}
	// failureLines are the records with message, and no record is at info but a declared event,
	// which is written whatever the level (connection_end, when a WebSocket connection ends).
	failureLines := func(t *testing.T, message string) []map[string]any {
		t.Helper()
		var found []map[string]any
		for _, record := range loggedRecords(t) {
			if _, declared := record["event"]; declared {
				continue
			}
			require.NotEqual(t, "info", record["level"], "a line below warn was written: %v", record["message"])
			if record["message"] == message {
				found = append(found, record)
			}
		}
		return found
	}

	for _, tc := range []struct {
		name, apiInterface, method, path, failureLine string
		newListener                                   newTestListener
	}{
		{"jsonrpc POST", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", "jsonrpc http", newJsonRPC},
		{"tendermintrpc POST", spectypes.APIInterfaceTendermintRPC, http.MethodPost, "/", "tendermint http in/out", newTendermint},
		{"rest POST", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/txs", "http in/out", newRest},
		{"rest PUT", spectypes.APIInterfaceRest, http.MethodPut, "/cosmos/tx/v1beta1/txs", "http in/out", newRest},
		{"graphql POST", spectypes.APIInterfaceGraphQL, http.MethodPost, "/", "graphql in/out", newGraphQL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			utils.ClearDebugLogBuffer()
			addr := serveWithFlags(t, tc.newListener, tc.apiInterface, newFailingRelay(), common.ConsumerCmdFlags{})
			req, err := http.NewRequest(tc.method, "http://"+addr+tc.path, strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, resp.Body)
			require.NoError(t, resp.Body.Close())

			lines := failureLines(t, tc.failureLine)
			require.Len(t, lines, 1)
			require.Equal(t, "error", lines[0]["level"])
			require.Equal(t, cut, lines[0]["request"], "the failure line's body")
		})
	}

	for _, ws := range []struct {
		name          string
		relay         RelaySender
		subscriptions WSSubscriptionManager
	}{
		{"websocket frame that does not parse", newFailingRelay(), nil},
		{"websocket relay that fails", newWSSendFailingRelay(), nil},
		{"websocket subscribe that fails", newWSSubscribeRelay(), failingSubscriptions{}},
	} {
		t.Run(ws.name, func(t *testing.T) {
			utils.ClearDebugLogBuffer()
			newListener := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
				return NewJrpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, nil, ws.subscriptions)
			}
			addr := serveWithFlags(t, newListener, spectypes.APIInterfaceJsonRPC, ws.relay, common.ConsumerCmdFlags{})
			client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", nil)
			require.NoError(t, err)
			defer client.Close()
			require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(body)))
			require.NoError(t, client.SetReadDeadline(time.Now().Add(3*time.Second)))
			_, _, err = client.ReadMessage() // the error reply, sent after the failure is logged
			require.NoError(t, err)

			var mine []map[string]any
			for _, record := range failureLines(t, "jsonrpc ws msg") {
				if record["path"] == addr {
					mine = append(mine, record)
				}
			}
			require.Len(t, mine, 1, "one failed frame, one failure line")
			require.Equal(t, "error", mine[0]["level"])
			require.Equal(t, cut, mine[0]["request"], "the failure line's frame")
		})
	}

	t.Run("grpc unary", func(t *testing.T) {
		utils.ClearDebugLogBuffer()
		sender := newGrpcRelay()
		newGrpc := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
			return NewGrpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, sender.parser)
		}
		addr := serveWithFlags(t, newGrpc, spectypes.APIInterfaceGrpc, sender, common.ConsumerCmdFlags{})
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var reply []byte
		require.Error(t, conn.Invoke(ctx, "/"+unaryApiName, []byte(body), &reply, grpc.ForceCodec(grpcproxy.RawBytesCodec{}), grpc.WaitForReady(true)))

		lines := failureLines(t, "grpc in/out")
		require.Len(t, lines, 1)
		// The gRPC listener hands the body over in the path slot.
		require.Equal(t, cut, lines[0]["path"], "the failure line's body")
	})
}

// A gRPC unary success writes its line at debug only, with the whole body; below debug the body is
// not copied for it. The copies are read off the bytes a call allocates: the difference between a
// call with a 1 MiB body and one with a small body, in bodies.
func TestGrpcListener_SuccessLineCopiesTheBodyOnlyAtDebug(t *testing.T) {
	invoke := func(t *testing.T, body []byte, calls int) {
		t.Helper()
		sender := newGrpcRelayAnswering("ok")
		newGrpc := func(ctx context.Context, endpoint *routersession.RPCEndpoint, relay RelaySender, logger *metrics.RPCConsumerLogs) ChainListener {
			return NewGrpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, sender.parser)
		}
		addr := serveWithFlags(t, newGrpc, spectypes.APIInterfaceGrpc, sender, common.ConsumerCmdFlags{})
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(4<<20)))
		require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for range calls {
			var reply []byte
			require.NoError(t, conn.Invoke(ctx, "/"+unaryApiName, body, &reply, grpc.ForceCodec(grpcproxy.RawBytesCodec{}), grpc.WaitForReady(true)))
		}
	}

	t.Run("debug", func(t *testing.T) {
		utils.EnableDebugLogBuffer(1000)
		t.Cleanup(utils.DisableDebugLogBuffer)
		atLogLevel(t, "debug")
		body := strings.Repeat("ab", 400)
		invoke(t, []byte(body), 1)
		var lines []map[string]any
		for _, record := range loggedRecords(t) {
			if record["message"] == "grpc in/out" {
				lines = append(lines, record)
			}
		}
		require.Len(t, lines, 1)
		require.Equal(t, "debug", lines[0]["level"])
		require.Equal(t, body, lines[0]["path"], "the success line carries the whole body")
	})

	t.Run("warn", func(t *testing.T) {
		if raceEnabled {
			t.Skip("the race detector changes what allocates")
		}
		atLogLevel(t, "warn")
		const calls = 20
		allocated := func(body []byte) float64 {
			invoke(t, body, 2) // warm the connection and the pools
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			invoke(t, body, calls)
			runtime.ReadMemStats(&after)
			return float64(after.TotalAlloc-before.TotalAlloc) / calls
		}
		large := bytes.Repeat([]byte("ab"), 1<<19)
		perBody := (allocated(large) - allocated([]byte("ab"))) / float64(len(large))
		// Two copies are the request's own: the buffer the body is received in, and the string
		// SendRelay is handed. A third is the success line's, which warn drops.
		require.Less(t, perBody, 2.5, "bodies allocated per call")
	})
}
