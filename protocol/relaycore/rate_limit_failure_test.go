package relaycore

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

func newTwoProviderProcessor(t *testing.T) (*RelayProcessor, *routersession.UsedProviders, func()) {
	t.Helper()
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, serverHandler, nil, "../../", nil)
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/17", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "dapp", "123.11")
	usedProviders := routersession.NewUsedProviders(nil)
	rp := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, RelayProcessorMetrics, newMockRelayStateMachine(protocolMessage, usedProviders))

	lockCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	require.Nil(t, usedProviders.TryLockSelection(lockCtx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"provider@a": &routersession.SessionInfo{}, "provider@b": &routersession.SessionInfo{}}, nil)
	closer := func() {
		if closeServer != nil {
			closeServer()
		}
	}
	return rp, usedProviders, closer
}

// startBatch opens a new selection batch of the given providers, so a follow-up
// WaitForResults expects exactly their responses — the shape of a retry round.
func startBatch(t *testing.T, usedProviders *routersession.UsedProviders, providers ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.Nil(t, usedProviders.TryLockSelection(ctx))
	sessions := routersession.ConsumerSessionsMap{}
	for _, provider := range providers {
		sessions[provider] = &routersession.SessionInfo{}
	}
	usedProviders.AddUsed(sessions, nil)
}

// upstream429Err is what the sender records for an upstream's HTTP 429: the upstream's answer,
// unwrapping to the typed rate-limit sentinel.
func upstream429Err(body string, retryAfter time.Duration) error {
	return &routersession.HTTPStatusError{StatusCode: http.StatusTooManyRequests, Body: []byte(body), RetryAfter: retryAfter}
}

func TestRateLimitedJSONRPCBodyDoesNotStopFailover(t *testing.T) {
	for _, code := range []int{-32005, -32601, -32602} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			rp, _, closer := newTwoProviderProcessor(t)
			defer closer()
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":"You've exceeded the RPS limit available on the current plan"}}`, code)
			go SendProtocolError(rp, "provider@a", time.Millisecond, upstream429Err(body, time.Second))
			go SendProtocolError(rp, "provider@b", 2*time.Millisecond, upstream429Err(body, time.Second))
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_ = rp.WaitForResults(ctx)

			summary := rp.GetResultsSummary()
			require.True(t, summary.OnlyRateLimited)
			require.False(t, summary.HasPermanentProtocolError, "the next eligible provider must remain reachable")
		})
	}
}

// Every attempt refused for rate: the policy summary says the failures were only rate limits, and
// the client gets the node's own 429 and body as is. It used to get a router-made 503 (MAG-4481 B).
func TestProcessingResult_AllRateLimitedIsTheNodes429(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendProtocolError(rp, "provider@a", time.Millisecond, upstream429Err(`{"error":"quota"}`, 30*time.Second))
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, upstream429Err(`{"error":"quota"}`, 0))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = rp.WaitForResults(ctx)

	summary := rp.GetResultsSummary()
	require.True(t, summary.OnlyRateLimited)
	require.False(t, summary.HasPermanentProtocolError, "a typed 429 must stay retryable")

	result, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusTooManyRequests, result.StatusCode)
	require.NotNil(t, result.GetClientFacing())
	require.Equal(t, http.StatusTooManyRequests, result.GetClientFacing().UpstreamStatus)
	require.Equal(t, `{"error":"quota"}`, string(result.GetClientFacing().UpstreamBody))
}

// Every attempt refused for rate with no node status to forward — a 429 on a WebSocket handshake,
// or a gRPC RESOURCE_EXHAUSTED, both of which unwrap to the typed rate-limit error. With no status
// set the HTTP listeners would answer 500; the client gets 429 instead, with no body invented.
func TestProcessingResult_AllRateLimitedWithoutNodeStatusIs429(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendProtocolError(rp, "provider@a", time.Millisecond, common.RateLimited(errors.New("websocket: bad handshake"), 0))
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, common.RateLimited(errors.New("websocket: bad handshake"), 0))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = rp.WaitForResults(ctx)

	require.True(t, rp.GetResultsSummary().OnlyRateLimited)
	result, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusTooManyRequests, result.StatusCode)
	require.Nil(t, result.GetClientFacing(), "no node answer was forwarded")
}

// A node's own 429 next to a 429 that carries no status: the node's answer is the reply, status
// and body as is, in either arrival order.
func TestProcessingResult_ForwardedNode429BeatsStatuslessRateLimit(t *testing.T) {
	for _, nodeFirst := range []bool{true, false} {
		rp, _, closer := newTwoProviderProcessor(t)
		nodeDelay, bareDelay := time.Millisecond, 2*time.Millisecond
		if !nodeFirst {
			nodeDelay, bareDelay = bareDelay, nodeDelay
		}
		go SendProtocolError(rp, "provider@a", nodeDelay, upstream429Err(`{"error":"quota"}`, 0))
		go SendProtocolError(rp, "provider@b", bareDelay, common.RateLimited(errors.New("websocket: bad handshake"), 0))
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		_ = rp.WaitForResults(ctx)
		cancel()

		require.True(t, rp.GetResultsSummary().OnlyRateLimited)
		result, err := rp.ProcessingResult()
		require.Error(t, err)
		require.Equal(t, http.StatusTooManyRequests, result.StatusCode)
		require.NotNil(t, result.GetClientFacing())
		require.Equal(t, `{"error":"quota"}`, string(result.GetClientFacing().UpstreamBody))
		closer()
	}
}

// Mixed failures keep today's shape — the best error's own result, status untouched (the
// listener applies its default) — and the summary does not claim only-rate-limited.
func TestProcessingResult_MixedFailuresUnchanged(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendProtocolError(rp, "provider@a", time.Millisecond, common.RateLimited(errors.New("HTTP 429"), 0))
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, errors.New("connection refused"))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = rp.WaitForResults(ctx)

	require.False(t, rp.GetResultsSummary().OnlyRateLimited)
	result, err := rp.ProcessingResult()
	require.Error(t, err)
	require.NotEqual(t, http.StatusServiceUnavailable, result.StatusCode, "only an all-rate-limited failure is 503")
	require.Equal(t, 0, result.StatusCode, "the protocol error's own result is returned as before")
}

// The status is stamped on a copy, never on the stored result. sendRelayWithRetries reuses one
// processor and calls ProcessingResult() per iteration, so an all-429 iteration must not leave a
// 429 behind for a later one to inherit.
func TestProcessingResult_RateLimited429DoesNotStick(t *testing.T) {
	rp, usedProviders, closer := newTwoProviderProcessor(t)
	defer closer()

	// Iteration 1: every failure is a rate limit.
	go SendProtocolError(rp, "provider@a", time.Millisecond, upstream429Err("", 0))
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, upstream429Err("", 0))
	firstCtx, cancelFirst := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelFirst()
	_ = rp.WaitForResults(firstCtx)

	result, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusTooManyRequests, result.StatusCode)

	// Iteration 2: the retry lands on an endpoint that is down rather than capped.
	startBatch(t, usedProviders, "provider@c")
	go SendProtocolError(rp, "provider@c", time.Millisecond, errors.New("connection refused"))
	secondCtx, cancelSecond := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelSecond()
	_ = rp.WaitForResults(secondCtx)

	require.False(t, rp.GetResultsSummary().OnlyRateLimited)
	_, err = rp.ProcessingResult()
	require.Error(t, err)
	for _, stored := range storedProtocolResults(t, rp) {
		require.Zero(t, stored.StatusCode, "the 429 must not have been stamped onto a stored result")
		require.Nil(t, stored.ClientFacing)
	}
}
