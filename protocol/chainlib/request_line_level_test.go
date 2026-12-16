package chainlib

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// At info, the first level that drops the request line, relayHTTP builds nothing for it: the body
// is not cut and logReceived, where each listener redacts the headers, is not called. At debug
// logReceived is called once, with the body cut.
func TestRelayHTTP_RequestLineBuildsNothingBelowDebug(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	base := &chainListenerBase{
		endpoint:    &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC},
		relaySender: &benchRelaySender{reply: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)},
		logger:      logger,
	}
	body, cut := longBodyWithRunesAtTheCuts()
	var (
		received     []httpRelayRequest
		logSafeCalls int
	)
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Post("/", base.relayHTTP(httpRelaySpec{
		request: func(fiberCtx *fiber.Ctx) httpRelayRequest {
			return httpRelayRequest{body: string(fiberCtx.Body()), logMethod: http.MethodPost, logPath: "/"}
		},
		logReceived: func(_ context.Context, _ uint64, _, _ string, req httpRelayRequest, _ []pairingtypes.Metadata) {
			received = append(received, req)
		},
		logModule: "request line level",
		logSafe: func(body string) string {
			logSafeCalls++
			return body
		},
	}))
	post := func(t *testing.T, level string) {
		t.Helper()
		atLogLevel(t, level)
		received, logSafeCalls = nil, 0
		resp, err := app.Test(httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	t.Run("info", func(t *testing.T) {
		post(t, "info")
		require.Empty(t, received, "logReceived is called for a line info drops")
		require.Zero(t, logSafeCalls, "a body is made safe to log for a line info drops")
	})
	t.Run("debug", func(t *testing.T) {
		post(t, "debug")
		require.Len(t, received, 1)
		require.Equal(t, cut, received[0].loggedBody, "the request line's body")
	})
}

// A gRPC unary call's request line is written at debug, with the call's headers redacted. At info,
// the first level that drops it, the line builds nothing: the headers are not redacted for it.
func TestGrpcRequestLine_BuildsNothingBelowDebug(t *testing.T) {
	ctx := utils.WithUniqueIdentifier(context.Background(), 4242)
	headers := []pairingtypes.Metadata{
		{Name: "content-type", Value: "application/grpc"},
		{Name: "authorization", Value: "Bearer the-callers-key"},
	}

	t.Run("debug", func(t *testing.T) {
		utils.EnableDebugLogBuffer(1000)
		t.Cleanup(utils.DisableDebugLogBuffer)
		atLogLevel(t, "debug")
		utils.ClearDebugLogBuffer()
		logGrpcRelayReceived(ctx, unaryApiName, headers)
		var lines []map[string]any
		for _, record := range loggedRecords(t) {
			if record["message"] == "in <<< GRPC Relay " {
				lines = append(lines, record)
			}
		}
		require.Len(t, lines, 1)
		require.Equal(t, "debug", lines[0]["level"])
		require.Equal(t, "4242", lines[0]["GUID"])
		require.Contains(t, lines[0], "_method")
		logged, _ := lines[0]["headers"].(string)
		require.Contains(t, logged, "content-type:application/grpc")
		require.NotContains(t, logged, "the-callers-key")
	})

	t.Run("info", func(t *testing.T) {
		if raceEnabled {
			t.Skip("testing.AllocsPerRun reads no stable count under -race; the run without -race asserts this")
		}
		atLogLevel(t, "info")
		require.Zero(t, testing.AllocsPerRun(100, func() { logGrpcRelayReceived(ctx, unaryApiName, headers) }), "allocations for a line info drops")
	})
}
