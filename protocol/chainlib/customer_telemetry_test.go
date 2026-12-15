package chainlib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

type listenerCustomerRecorder struct {
	metrics.NoOpConsumerMetrics
	mu       sync.Mutex
	received int
	terminal []metrics.CustomerTerminal
}

func (r *listenerCustomerRecorder) RecordCustomerReceived(string, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.received++
}

func (r *listenerCustomerRecorder) RecordCustomerOutcome(t metrics.CustomerTerminal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.terminal = append(r.terminal, t)
}

func (r *listenerCustomerRecorder) snapshot() (int, []metrics.CustomerTerminal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.received, append([]metrics.CustomerTerminal(nil), r.terminal...)
}

type listenerCustomerRelay struct{ recordingRelaySender }

func (r *listenerCustomerRelay) SendRelay(ctx context.Context, url, req, connectionType, dappID, consumerIp string, data *metrics.RelayMetrics, md []pairingtypes.Metadata) (*common.RelayResult, error) {
	if data.Customer == nil {
		return nil, errors.New("customer receipt was missing before parse")
	}
	data.ApiMethod = "normalized_test_method"
	switch {
	case strings.Contains(req, "parse-failure"):
		return nil, errors.New("malformed request")
	case strings.Contains(req, "node-failure"):
		return &common.RelayResult{StatusCode: 200, Reply: &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node failed"}}`)}, IsNodeError: true, CustomerError: common.RouterErrorNodeServerError}, nil
	case strings.Contains(req, "cache-primary"):
		return &common.RelayResult{StatusCode: 200, Reply: &pairingtypes.RelayReply{Data: []byte(`{"result":1}`)}, CacheLookup: common.CacheLookupReport{ServedTier: common.CacheTierPrimary}}, nil
	case strings.Contains(req, "cache-secondary"):
		return &common.RelayResult{StatusCode: 200, Reply: &pairingtypes.RelayReply{Data: []byte(`{"result":1}`)}, CacheLookup: common.CacheLookupReport{ServedTier: common.CacheTierSecondary}}, nil
	default:
		return &common.RelayResult{StatusCode: 200, Reply: &pairingtypes.RelayReply{Data: []byte(`{"result":1}`)}, ProviderInfo: common.ProviderInfo{ProviderAddress: "test-provider"}}, nil
	}
}

func TestCustomerHTTPListenersCountBeforeParseAndExcludeHealth(t *testing.T) {
	for _, tc := range []struct{ name, api, method, path string }{
		{"jsonrpc", "jsonrpc", http.MethodPost, "/"}, {"rest POST", "rest", http.MethodPost, "/test"}, {"rest GET", "rest", http.MethodGet, "/test"}, {"tendermint POST", "tendermintrpc", http.MethodPost, "/"}, {"tendermint GET", "tendermintrpc", http.MethodGet, "/status"}, {"graphql", "graphql", http.MethodPost, "/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			recorder := &listenerCustomerRecorder{}
			logger, err := metrics.NewRPCConsumerLogs(recorder, nil, nil)
			require.NoError(t, err)
			endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: tc.api, HealthCheckPath: common.DEFAULT_HEALTH_PATH}
			relay := &listenerCustomerRelay{}
			var listener ChainListener
			switch tc.api {
			case "jsonrpc":
				listener = NewJrpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, nil, nil)
			case "rest":
				listener = NewRestChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger)
			case "tendermintrpc":
				listener = NewTendermintRpcChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger, nil, nil)
			case "graphql":
				listener = NewGraphQLChainListener(ctx, endpoint, relay, alwaysHealthyReporter{}, logger)
			}
			go listener.Serve(ctx, common.ConsumerCmdFlags{})
			require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, 10*time.Millisecond)
			client := &http.Client{Timeout: 3 * time.Second}
			defer client.CloseIdleConnections()
			send := func(path, body string) {
				req, err := http.NewRequest(tc.method, "http://"+listener.GetListeningAddress()+path, strings.NewReader(body))
				require.NoError(t, err)
				req.Header.Set("X-Request-Id", "client-owned-id")
				req.Header.Set("Content-Type", "application/json")
				response, err := client.Do(req)
				require.NoError(t, err)
				_, err = io.Copy(io.Discard, response.Body)
				require.NoError(t, err)
				require.NoError(t, response.Body.Close())
			}
			cases := []struct{ body, outcome, tier string }{{"ok", "success", "none"}, {"parse-failure", "failure", "none"}, {"node-failure", "failure", "none"}, {"cache-primary", "success", "primary"}, {"cache-secondary", "success", "secondary"}}
			if tc.method == http.MethodGet {
				cases = cases[:1]
			}
			for _, test := range cases {
				send(tc.path, test.body)
			}
			received, terminal := recorder.snapshot()
			require.Equal(t, len(cases), received)
			require.Len(t, terminal, len(cases))
			seen := map[string]bool{}
			for i, test := range cases {
				require.Equal(t, test.outcome, terminal[i].Outcome)
				require.Equal(t, test.tier, terminal[i].CacheTier)
				require.Equal(t, "client-owned-id", terminal[i].RequestID)
				require.False(t, seen[terminal[i].GUID])
				seen[terminal[i].GUID] = true
			}
			healthResponse, err := client.Get("http://" + listener.GetListeningAddress() + common.DEFAULT_HEALTH_PATH)
			require.NoError(t, err)
			_, _ = io.Copy(io.Discard, healthResponse.Body)
			_ = healthResponse.Body.Close()
			after, _ := recorder.snapshot()
			require.Equal(t, received, after, "readiness probe must never be a customer request")
		})
	}
}

func TestGRPCCustomerAdmissionSurvivesStreamingProbeAndUnaryFallback(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		t.Run(fmt.Sprint(malformed), func(t *testing.T) {
			sender := newGrpcRelay()
			if malformed {
				sender.parse = func(relayCall) (ProtocolMessage, error) { return nil, errors.New("malformed chain request") }
			}
			listener := newStreamingListener(t, sender)
			recorder := &listenerCustomerRecorder{}
			logger, err := metrics.NewRPCConsumerLogs(recorder, nil, nil)
			require.NoError(t, err)
			listener.logger = logger
			ctx, finish := listener.beginGRPCCustomerRequest(context.Background(), unaryApiName)
			received, _ := recorder.snapshot()
			require.Equal(t, 1, received, "receipt precedes the exploratory parse")
			data := grpcCustomerMetrics(ctx)
			require.NotNil(t, data)
			require.NotNil(t, data.Customer)
			response, err := listener.makeStreamRelayCallback(newStubGRPCSubscriptionManager(), false)(ctx, unaryApiName, []byte("{}"))
			require.NoError(t, err)
			require.Nil(t, response)
			// The unary listener completes the same lifecycle; the proxy's finalizer
			// cannot count it again when its dispatch returns.
			md := metadata.MD{}
			var finalErr error
			if malformed {
				finalErr = common.RouterErrorUserParseError
			}
			logger.AddMetricForGrpc(data, finalErr, &md)
			finish(finalErr)
			received, terminal := recorder.snapshot()
			require.Equal(t, 1, received)
			require.Len(t, terminal, 1)
			if malformed {
				require.Equal(t, "failure", terminal[0].Outcome)
			} else {
				require.Equal(t, "success", terminal[0].Outcome)
			}
		})
	}
}

func TestCustomerPartialBatchDoesNotAlterRoutingResult(t *testing.T) {
	for _, body := range []struct {
		name, body, outcome string
		partial             bool
	}{
		{"success", `[{"id":1,"result":null},{"id":2,"result":3}]`, "success", false},
		{"error null", `[{"id":1,"result":1,"error":null}]`, "success", false},
		{"empty error beside result", `[{"id":1,"result":1,"error":{"code":0,"message":""}}]`, "success", false},
		{"missing result", `[{"id":1,"result":3},{"id":2}]`, "failure", true},
		{"malformed batch", `[{"id":1,"result":3},`, "failure", true},
		{"empty error without result", `[{"id":1,"error":{}}]`, "failure", false},
		{"partial", `[{"id":1,"result":3},{"id":2,"error":{"code":-32602,"message":"invalid params secret"}}]`, "failure", true},
		{"all failed", `[{"id":1,"error":{"code":-32602,"message":"invalid params"}}]`, "failure", false},
	} {
		t.Run(body.name, func(t *testing.T) {
			recorder := &listenerCustomerRecorder{}
			logger, err := metrics.NewRPCConsumerLogs(recorder, nil, nil)
			require.NoError(t, err)
			data := metrics.NewRelayAnalytics("customer", "ETH1", "jsonrpc")
			logger.BeginCustomerRequest(context.Background(), data)
			result := &common.RelayResult{Reply: &pairingtypes.RelayReply{}, StatusCode: 200}
			result.Reply.Data = []byte(body.body)
			observeCustomerReply(data, result)
			require.False(t, result.IsNodeError, "telemetry must not change retry classification")
			require.Nil(t, result.CustomerError, "telemetry only owns its snapshot")
			logger.AddMetricForHttp(data, nil, nil)
			require.Equal(t, body.outcome, recorder.terminal[0].Outcome)
			require.Equal(t, body.partial, recorder.terminal[0].PartialBatch)
			require.NotContains(t, recorder.terminal[0].ErrorMessage, "secret")
		})
	}
}
