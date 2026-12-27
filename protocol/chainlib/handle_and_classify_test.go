package chainlib

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHandleAndClassify_MethodNotFoundIsRetryable(t *testing.T) {
	// GIVEN a "method not found" error
	// WHEN handleAndClassify processes it
	// THEN it is wrapped as NODE_METHOD_NOT_FOUND, which since MAG-2771 is a claim about this node:
	// retryable on another provider, not a router-terminal unsupported method
	err := errors.New("method not found")
	result := handleAndClassify(context.Background(), err, common.TransportJsonRPC, common.ChainFamilyEVM, "", "jsonrpc", &genericErrorHandler{})
	require.NotNil(t, result)
	assert.True(t, errors.Is(result, common.RouterErrorNodeMethodNotFound))
	assert.False(t, IsUnsupportedMethodErrorType(result))
	assert.True(t, ShouldRetryError(result), "another provider may serve the method")
}

func TestHandleAndClassify_NonRetryableError(t *testing.T) {
	// GIVEN a non-retryable node error (e.g., nonce too low)
	// WHEN handleAndClassify processes it
	// THEN it returns a SolanaNonRetryableError wrapper (non-retryable indicator)
	err := errors.New("nonce too low")
	result := handleAndClassify(context.Background(), err, common.TransportJsonRPC, common.ChainFamilyEVM, "", "jsonrpc", &genericErrorHandler{})
	require.NotNil(t, result)
	assert.True(t, IsSolanaNonRetryableErrorType(result))
}

func TestHandleAndClassify_RetryableError(t *testing.T) {
	// GIVEN a retryable error (e.g., a node that is syncing)
	// WHEN handleAndClassify processes it
	// THEN it is wrapped (classified) but not as unsupported-method or non-retryable
	err := errors.New("node is syncing")
	result := handleAndClassify(context.Background(), err, common.TransportJsonRPC, common.ChainFamilyEVM, "", "jsonrpc", &genericErrorHandler{})
	require.NotNil(t, result)
	assert.True(t, errors.Is(result, common.RouterErrorNodeSyncing))
	assert.False(t, IsUnsupportedMethodErrorType(result))
	assert.False(t, IsSolanaNonRetryableErrorType(result))
}

func TestHandleAndClassify_UnknownError(t *testing.T) {
	// GIVEN a completely unknown error
	// WHEN handleAndClassify processes it
	// THEN it falls through to handleGenericErrors (no special wrapping)
	err := errors.New("something completely unexpected")
	result := handleAndClassify(context.Background(), err, common.TransportJsonRPC, common.ChainFamilyEVM, "", "jsonrpc", &genericErrorHandler{})
	assert.False(t, IsUnsupportedMethodErrorType(result))
	assert.False(t, IsSolanaNonRetryableErrorType(result))
}

func TestClassifyNodeError_NilError(t *testing.T) {
	result := ClassifyNodeError(nil, -1, common.TransportJsonRPC)
	assert.Nil(t, result)
}

func TestClassifyNodeError_PlainError(t *testing.T) {
	result := ClassifyNodeError(errors.New("nonce too low"), common.ChainFamilyEVM, common.TransportJsonRPC)
	require.NotNil(t, result)
	assert.Equal(t, common.RouterErrorChainNonceTooLow, result)
}

func TestClassifyNodeError_GRPCStatusError(t *testing.T) {
	// gRPC Unimplemented is the node saying it does not implement the method: NODE_UNIMPLEMENTED,
	// node-capability and retryable since MAG-2771, because another gateway may implement it.
	grpcErr := status.Error(codes.Unimplemented, "method not implemented")
	result := ClassifyNodeError(grpcErr, -1, common.TransportGRPC)
	require.NotNil(t, result)
	assert.Equal(t, common.RouterErrorNodeUnimplemented, result)
	assert.True(t, result.SubCategory.IsNodeCapability())
	assert.True(t, result.Retryable)
}

func TestClassifyNodeError_HTTPError(t *testing.T) {
	// HTTPError with JSON-RPC body containing error code
	httpErr := rpcclient.HTTPError{
		StatusCode: 200,
		Body:       []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}`),
	}
	result := ClassifyNodeError(httpErr, -1, common.TransportJsonRPC)
	require.NotNil(t, result)
	assert.Equal(t, common.RouterErrorNodeMethodNotFound, result)
}

// TestExtractNodeErrorDetails_JSONRPCBodyBeatsHTTPStatus locks in the priority
// rule documented on ExtractNodeErrorDetails: a JSON-RPC error body inside an
// rpcclient.HTTPError MUST win over the wrapping HTTP status. Before the fix,
// the HTTP status unconditionally overwrote the JSON-RPC code, which caused
// classification to lose the structured error code.
//
// MAG-1666 update: when the wrapping HTTPError carries a non-2xx status, the
// extracted message is now prefixed with "HTTP <status>: " so the
// HTTPStatusContains(N) classifier rules can fire for upstreams that respond
// with HTTP 4xx + JSON-RPC body and a generic body code. The body message is
// preserved (the prefix is additive composition, not a replacement) and the
// body's JSON-RPC code still wins the priority race because CodeEquals
// matchers are evaluated before any message-based matcher — including
// HTTPStatusContains. This test continues to assert both: the code is
// untouched, and the body message remains the suffix of the composed string.
func TestExtractNodeErrorDetails_JSONRPCBodyBeatsHTTPStatus(t *testing.T) {
	// Use code 3 (generic JSON-RPC server error reserved range) with an
	// opaque message so the classifier cannot fall back to a message matcher.
	// If priority is broken the returned code would be 400 (HTTP status),
	// which matches no matcher and classifies as Unknown.
	httpErr := rpcclient.HTTPError{
		StatusCode: 400,
		Body:       []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32700,"message":"opaque"}}`),
	}
	code, msg := ExtractNodeErrorDetails(httpErr)
	assert.Equal(t, -32700, code, "JSON-RPC body code must beat HTTP status")
	assert.Equal(t, "HTTP 400: opaque", msg,
		"composed message must carry the HTTP status prefix AND the JSON-RPC body message")

	// End-to-end: classification must honour the extracted JSON-RPC code.
	// CodeEquals(-32700) runs before any HTTPStatusContains rule, so the
	// JSON-RPC code wins despite the new HTTP prefix on the message.
	result := ClassifyNodeError(httpErr, -1, common.TransportJsonRPC)
	require.NotNil(t, result)
	assert.Equal(t, common.RouterErrorNodeParseError, result,
		"-32700 must classify as NODE_PARSE_ERROR (MAG-5248 item 4); if the HTTP status overwrote the code we'd get the status's verdict")
}

// TestExtractNodeErrorDetails_HTTPStatusFallback covers the third-priority
// branch: a raw HTTPError with no recoverable JSON-RPC body falls back to the
// HTTP status code.
func TestExtractNodeErrorDetails_HTTPStatusFallback(t *testing.T) {
	httpErr := rpcclient.HTTPError{
		StatusCode: 503,
		Body:       []byte(`<html>Service Unavailable</html>`),
	}
	code, _ := ExtractNodeErrorDetails(httpErr)
	assert.Equal(t, 503, code, "HTTP status must be used when no JSON-RPC body is recoverable")
}

func TestUnwrapRouterError_FromWrapped(t *testing.T) {
	err := common.NewRouterError(common.RouterErrorChainNonceTooLow, "test")
	le := common.AsRouterError(err)
	require.NotNil(t, le)
	assert.Equal(t, common.RouterErrorChainNonceTooLow, le)
}

func TestUnwrapRouterError_FromPlainError(t *testing.T) {
	le := common.AsRouterError(errors.New("plain"))
	assert.Nil(t, le)
}

func TestUnwrapRouterError_Nil(t *testing.T) {
	le := common.AsRouterError(nil)
	assert.Nil(t, le)
}

func TestHandleAndClassify_JsonRPCMethodNotFound(t *testing.T) {
	// GIVEN a "method not found" error (message-based match)
	// WHEN classified with TransportJsonRPC
	// THEN its SubCategory is node-capability: the node answered about itself (MAG-2771)
	err := errors.New("method not found")
	result := handleAndClassify(context.Background(), err, common.TransportJsonRPC, common.ChainFamilyEVM, "", "jsonrpc", &genericErrorHandler{})
	require.NotNil(t, result)
	routerErr := common.AsRouterError(result)
	require.NotNil(t, routerErr)
	assert.True(t, routerErr.SubCategory.IsNodeCapability())
	assert.False(t, IsUnsupportedMethodErrorType(result))
}

func TestHandleAndClassify_MethodNotSupported(t *testing.T) {
	// GIVEN a "method not supported" error (retryable — disabled on this node, try another)
	// WHEN handleAndClassify processes it
	// THEN it is wrapped so callers can observe the Retryable=true signal via errors.Is
	err := errors.New("method not supported")
	result := handleAndClassify(context.Background(), err, common.TransportJsonRPC, common.ChainFamilyEVM, "", "jsonrpc", &genericErrorHandler{})
	require.NotNil(t, result, "retryable classified errors must be wrapped, not silently dropped")
	assert.True(t, errors.Is(result, common.RouterErrorNodeMethodNotSupported))
	assert.False(t, IsUnsupportedMethodErrorType(result), "method not supported is retryable, not a hard unsupported-method")
	assert.True(t, ShouldRetryError(result), "Retryable=true must be surfaced to the retry logic")
}

// metricCounter captures calls to the error metrics callback so tests can
// assert the exact number of emissions for a single handleAndClassify call.
type metricCounter struct {
	mu    sync.Mutex
	count int
	last  struct {
		code         uint32
		name         string
		category     string
		apiInterface string
		source       common.ErrorSource
	}
}

func (m *metricCounter) callback() common.ErrorMetricsCallback {
	return func(code uint32, name string, category string, retryable bool, chainID string, apiInterface string, source common.ErrorSource) {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.count++
		m.last.code = code
		m.last.name = name
		m.last.category = category
		m.last.apiInterface = apiInterface
		m.last.source = source
	}
}

func (m *metricCounter) snapshot() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.count
}

// TestHandleAndClassify_SingleMetricPerCall verifies the single-emit invariant:
// every path through handleAndClassify emits exactly one metric (including the
// Unknown + handleGenericErrors branch, which previously double-logged via both
// LogCodedError and FormatProduction).
func TestHandleAndClassify_SingleMetricPerCall(t *testing.T) {
	tests := []struct {
		name         string
		err          error
		expectedCode uint32
	}{
		{
			name:         "classified non-Unknown",
			err:          errors.New("method not found"),
			expectedCode: common.RouterErrorNodeMethodNotFound.Code,
		},
		{
			name:         "classified retryable",
			err:          errors.New("node is syncing"),
			expectedCode: common.RouterErrorNodeSyncing.Code,
		},
		{
			name:         "Unknown fall-through (handleGenericErrors returns nil)",
			err:          errors.New("something completely unexpected"),
			expectedCode: common.RouterErrorUnknown.Code,
		},
		{
			// net.ErrClosed is not in the registry (classifies Unknown), but
			// handleGenericErrors recognises it and logs via FormatProduction.
			// The handler routes the metric through EmitErrorMetric only for
			// this path so the structured log fires exactly once while the
			// Prometheus counter still increments. (io.EOF used to be the example
			// here; it classifies as PROTOCOL_CONNECTION_CLOSED since MAG-4242.)
			name:         "Unknown + handleGenericErrors logs (net.ErrClosed)",
			err:          net.ErrClosed,
			expectedCode: common.RouterErrorUnknown.Code,
		},
		{
			name:         "EOF is a closed connection, not Unknown",
			err:          io.EOF,
			expectedCode: common.RouterErrorConnectionClosed.Code,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mc := &metricCounter{}
			common.SetErrorMetricsCallback(mc.callback())
			defer common.SetErrorMetricsCallback(nil)

			handleAndClassify(context.Background(), tt.err, common.TransportJsonRPC, common.ChainFamilyEVM, "ETH1", "jsonrpc", &genericErrorHandler{})

			assert.Equal(t, 1, mc.snapshot(), "exactly one metric must fire per handleAndClassify call")
			assert.Equal(t, tt.expectedCode, mc.last.code, "metric must reflect the final classification")
		})
	}
}

// The counter records the proxy's own interface, not the transport its errors classify by (GraphQL
// classifies as REST), and the source the ctx was tagged with (MAG-5598).
func TestHandleAndClassify_CountsTheProxysInterfaceAndTheCtxsSource(t *testing.T) {
	m := &metricCounter{}
	common.SetErrorMetricsCallback(m.callback())
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })

	boot := common.WithErrorSource(context.Background(), common.ErrorSourceBoot)
	_ = newNodeErrorHandler(common.TransportREST, "ETH1", "graphql").HandleNodeError(boot, errors.New("connection refused"))
	require.Equal(t, 1, m.count)
	require.Equal(t, "graphql", m.last.apiInterface)
	require.Equal(t, common.ErrorSourceBoot, m.last.source)

	_ = newNodeErrorHandler(common.TransportJsonRPC, "ETH1", "tendermintrpc").HandleNodeError(context.Background(), errors.New("connection refused"))
	require.Equal(t, 2, m.count)
	require.Equal(t, "tendermintrpc", m.last.apiInterface)
	require.Equal(t, common.ErrorSourceClient, m.last.source, "an untagged ctx is a client's")
}
