package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDirectRPCRelaySender_SendDirectRelay(t *testing.T) {
	// Create mock JSON-RPC server
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify request format
		assert.Equal(t, "POST", r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		// Return mock JSON-RPC response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1234"}`))
	}))
	defer mockServer.Close()

	// Create direct RPC connection
	ctx := context.Background()
	nodeUrl := common.NodeUrl{Url: mockServer.URL}

	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)
	require.NotNil(t, directConn)

	// Create DirectRPCRelaySender with endpoint name
	sender := &DirectRPCRelaySender{
		directConnection: directConn,
		endpointName:     "test-endpoint",
	}

	// Create mock chain message
	chainMessage := createMockChainMessage(t, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)

	// Send relay
	result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)

	// Verify results
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.NotNil(t, result.Reply)
	assert.NotNil(t, result.Reply.Data)
	assert.True(t, result.Finalized)
	assert.Equal(t, 200, result.StatusCode)
	// Provider address should be the sanitized endpoint name (not full URL with potential API keys)
	assert.Equal(t, "test-endpoint", result.ProviderInfo.ProviderAddress)

	// Verify response data
	assert.Contains(t, string(result.Reply.Data), "0x1234")
}

// TestDirectRPCRelaySender_MalformedJSONResponseRoutesAsTransportError pins
// the wrong-data fix for MAG-1718: when an upstream returns 2xx with a body
// that fails json.Valid (truncated bytes, corrupted upstream encoder), the
// router must classify it as a transport-level failure — same bucket as a
// connection RST — and return an error from SendDirectRelay rather than a
// healthy-looking RelayResult. This means the relay pipeline retries against
// another provider and the failure is attributed as a ProtocolError, not a
// NodeError, so per-provider health dashboards correctly identify flaky
// upstreams. A regression here would re-introduce the silent-forwarding bug.
//
// The test also asserts that the returned error wraps a *common.RouterError so a
// future refactor that bypasses classifyAndWrap (and loses the protocol-error
// classification) would be caught.
func TestDirectRPCRelaySender_MalformedJSONResponseRoutesAsTransportError(t *testing.T) {
	assertTransportError := func(t *testing.T, err error, bodyKind string) {
		t.Helper()
		require.Error(t, err, "%s body must surface as transport-level error, not a RelayResult", bodyKind)
		require.Contains(t, err.Error(), "malformed")
		var wrapped *common.RouterWrappedError
		require.True(t, errors.As(err, &wrapped),
			"transport error must be wrapped via classifyAndWrap so the protocol-error classifier sees it")
		require.NotNil(t, wrapped.RouterErr, "wrapped error must carry a classified RouterError")
	}

	t.Run("jsonrpc_truncated_body", func(t *testing.T) {
		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			// Truncated mid-write — the shape from the ticket.
			w.Write([]byte(`{"jsonrpc":"2.0","id":1,"resu`))
		}))
		defer mockServer.Close()

		ctx := context.Background()
		directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: mockServer.URL}, 5, "")
		require.NoError(t, err)

		sender := &DirectRPCRelaySender{
			directConnection: directConn,
			endpointName:     "truncated-upstream",
			chainFamily:      common.ChainFamilyEVM,
		}
		chainMessage := createMockChainMessage(t, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)

		result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
		require.Nil(t, result, "no RelayResult is built on the transport-error path")
		assertTransportError(t, err, "truncated JSON-RPC")
	})

	t.Run("jsonrpc_garbage_body", func(t *testing.T) {
		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`<html>upstream proxy error</html>`))
		}))
		defer mockServer.Close()

		ctx := context.Background()
		directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: mockServer.URL}, 5, "")
		require.NoError(t, err)

		sender := &DirectRPCRelaySender{
			directConnection: directConn,
			endpointName:     "garbage-upstream",
			chainFamily:      common.ChainFamilyEVM,
		}
		chainMessage := createMockChainMessage(t, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)

		result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
		require.Nil(t, result)
		assertTransportError(t, err, "non-JSON JSON-RPC")
	})

	t.Run("rest_truncated_body", func(t *testing.T) {
		// REST's malformed-JSON detection is gated on looksLikeJSONOpening,
		// so a body that opens with '{' but is truncated must be flagged.
		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"height":"12345","tx_respo`))
		}))
		defer mockServer.Close()

		ctx := context.Background()
		directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: mockServer.URL}, 5, "")
		require.NoError(t, err)

		sender := &DirectRPCRelaySender{
			directConnection: directConn,
			endpointName:     "truncated-rest-upstream",
			chainFamily:      common.ChainFamilyEVM,
		}
		chainMessage := createMockRESTChainMessage(t, "/cosmos/bank/v1beta1/balances/cosmos1foo")

		result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
		require.Nil(t, result)
		assertTransportError(t, err, "truncated REST")
		require.Contains(t, err.Error(), "REST", "synthetic error message must identify the transport")
	})

	t.Run("rest_non_json_body_passes_through", func(t *testing.T) {
		// REST endpoints can legitimately serve plain text or binary content.
		// The looksLikeJSONOpening gate must skip the json.Valid check in
		// that case so we don't false-flag healthy non-JSON responses.
		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`raw text response from a non-JSON endpoint`))
		}))
		defer mockServer.Close()

		ctx := context.Background()
		directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: mockServer.URL}, 5, "")
		require.NoError(t, err)

		sender := &DirectRPCRelaySender{
			directConnection: directConn,
			endpointName:     "plain-text-rest-upstream",
			chainFamily:      common.ChainFamilyEVM,
		}
		chainMessage := createMockRESTChainMessage(t, "/some/non-json/endpoint")

		result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
		require.NoError(t, err, "non-JSON REST bodies must pass through, not be flagged as malformed")
		require.NotNil(t, result)
	})

	// Note: the schema-incomplete case (well-formed JSON missing both fields)
	// is detected at the application layer by JsonrpcMessage.CheckResponseError
	// and stays on the node-error path. That distinction is covered in the
	// jsonRPCMessage_test.go unit tests since exercising the real chain message
	// here would require full chain-parser construction.
}

// TestDirectRPCRelaySender_EmptyMessageErrorIsNodeError pins MAG-3991 at the
// sender, with the real JSON-RPC verdict plugged in: a node that answers
// {"error":{"code":-32000,"message":""}} failed the request exactly as one whose
// message has text. Read as a success, the reply carried IsNodeError=false, so
// the relay ended on it — no router-identified-node-error header, no failover, a
// cache write of the error as the answer, and nothing scored against the node.
func TestDirectRPCRelaySender_EmptyMessageErrorIsNodeError(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":""}}`))
	}))
	defer mockServer.Close()

	ctx := context.Background()
	directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: mockServer.URL}, 5, "")
	require.NoError(t, err)

	sender := &DirectRPCRelaySender{
		directConnection: directConn,
		endpointName:     "empty-error-upstream",
		chainFamily:      common.ChainFamilyEVM,
	}
	chainMessage := &mockChainMessage{
		requestData:        []byte(`{"jsonrpc":"2.0","method":"eth_getBalance","params":["0xDEAD","latest"],"id":1}`),
		checkResponseError: rpcInterfaceMessages.JsonrpcMessage{}.CheckResponseError,
	}

	result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, result.IsNodeError,
		"an empty-message error must be a node error: the flag gates the header, the cache write and failover")
	// -32000 with no row is unknown (MAG-5248 items 2 and 3): retried on another provider and not
	// counted against this one.
	require.False(t, result.IsNonRetryable, "the relay must be free to fail over to a healthy node")
	require.False(t, result.IsNodeAtFault, "an unknown reply is not counted against the endpoint's health")
	require.False(t, shouldFailSessionForResult(nil, result), "nor against its session")
	require.False(t, relayProvesEndpointHealthy(result), "an error must not reset the endpoint's health")
}

// TestDirectRPCRelaySender_A429IsNotANodeError pins MAG-3030 at the sender, with the real JSON-RPC
// verdict plugged in. A 429 is the upstream refusing for rate before any node answered, whatever its
// body says: relayInnerDirect fails the attempt on the status alone, so a node-error flag on it could
// only reach the client, as router-identified-node-error on a relay no node answered. The rate-limit
// flags still come from the classification. A 4xx whose body is the node's own JSON-RPC error stays
// a node error.
func TestDirectRPCRelaySender_A429IsNotANodeError(t *testing.T) {
	cases := []struct {
		name            string
		status          int
		contentType     string
		body            string
		wantNodeError   bool
		wantRateLimited bool
	}{
		{"429 with a prose body", http.StatusTooManyRequests, "text/plain", "Too Many Requests", false, true},
		{"429 with an HTML body", http.StatusTooManyRequests, "text/html", "<html><body><h1>429 Too Many Requests</h1></body></html>", false, true},
		{"429 with a JSON-RPC error", http.StatusTooManyRequests, "application/json", `{"jsonrpc":"2.0","id":1,"error":{"code":429,"message":"Your app has exceeded its compute units per second capacity"}}`, false, true},
		{"400 with a JSON-RPC error", http.StatusBadRequest, "application/json", `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string has length 3"}}`, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer mockServer.Close()

			ctx := context.Background()
			directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: mockServer.URL}, 5, "")
			require.NoError(t, err)
			sender := &DirectRPCRelaySender{
				directConnection: directConn,
				endpointName:     "refusing-upstream",
				chainFamily:      common.ChainFamilyEVM,
			}
			chainMessage := &mockChainMessage{
				requestData:        []byte(`{"jsonrpc":"2.0","method":"eth_getBalance","params":["0xDEAD","latest"],"id":1}`),
				checkResponseError: rpcInterfaceMessages.JsonrpcMessage{}.CheckResponseError,
			}

			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, tc.wantNodeError, result.IsNodeError, "is it the node's answer")
			assert.Equal(t, tc.wantRateLimited, result.IsRateLimited, "the rate limit is still classified")
		})
	}
}

func TestDirectRPCRelaySender_SendDirectRelay_Timeout(t *testing.T) {
	// Create slow mock server that exceeds timeout
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second) // Sleep longer than timeout
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1234"}`))
	}))
	defer mockServer.Close()

	// Create direct RPC connection
	ctx := context.Background()
	nodeUrl := common.NodeUrl{Url: mockServer.URL}

	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)

	// Create sender
	sender := &DirectRPCRelaySender{
		directConnection: directConn,
		endpointName:     "test-timeout-endpoint",
	}

	// Create mock chain message
	chainMessage := createMockChainMessage(t, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)

	// Send relay with short timeout
	result, err := sender.SendDirectRelay(ctx, chainMessage, 100*time.Millisecond)

	// Should timeout — error preserves original message, classification in metadata
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "deadline exceeded")
}

func TestDirectRPCRelaySender_SendDirectRelay_ServerError(t *testing.T) {
	// Create mock server that returns error
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error":"service unavailable"}`))
	}))
	defer mockServer.Close()

	// Create direct RPC connection
	ctx := context.Background()
	nodeUrl := common.NodeUrl{Url: mockServer.URL}

	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)

	// Create sender
	sender := &DirectRPCRelaySender{
		directConnection: directConn,
		endpointName:     "test-error-endpoint",
	}

	// Create mock chain message
	chainMessage := createMockChainMessage(t, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)

	// Send relay
	result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)

	// Should return error for 5xx status codes — error preserves original HTTP status
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), "503")
}

// TestDirectRPCRelaySender_HTTPStatusPrefixReachesClassifier_MAG1666 is the
// call-site regression test for the MAG-1666 fix. The classifier-level test
// (TestClassifyError_GenericJsonRPCHTTPStatusMappings) only proves the matcher
// fires on an already-prefixed string; it can't catch a regression where the
// call site at direct_rpc_relay.go::sendJSONRPCRelay stops prepending
// "HTTP <status>: " to the classifier message.
//
// The discriminator: when the upstream returns HTTP 404/413 with a JSON-RPC
// body whose code is generic (-1, not in the registry), the only signal that
// can route classification to a non-retryable RouterError is the HTTP status
// digits in the message. A bare/inert message (no substring matcher hits)
// classifies to RouterErrorUnknown (retryable), so IsNonRetryable flips between
// true (prefix present) and false (prefix removed).
func TestDirectRPCRelaySender_HTTPStatusPrefixReachesClassifier_MAG1666(t *testing.T) {
	// The bare error message returned by CheckResponseError. Must be inert —
	// no substring like "endpoint not found" / "method not allowed" / "request
	// too large" or any other classifier matcher token, or the regression
	// would be masked by a different matcher firing.
	const bareErrorMessage = "upstream returned error"

	// Discriminator assertion: without the call site's prefix, this exact
	// (transport, errorCode, message) combination must classify to
	// RouterErrorUnknown. If a future matcher swallows it, the test must fail
	// loudly here rather than producing a confusing failure below.
	require.Equal(t,
		common.RouterErrorUnknown,
		common.ClassifyError(nil, common.ChainFamilyEVM, common.TransportJsonRPC, -1, bareErrorMessage),
		"bare message must classify to UNKNOWN without the HTTP <status>: prefix — "+
			"otherwise this test cannot prove the prefix is what flipped the verdict")

	// What the prefix lets the classifier see. Without it the bare message is UNKNOWN and every flag
	// is false, so either expectation below proves the prefix arrived.
	tests := []struct {
		name             string
		statusCode       int
		wantNonRetryable bool
		wantCapability   bool
	}{
		// MAG-2771: the node's refusal of the route, retried on another provider.
		{name: "HTTP 404 → NODE_ENDPOINT_NOT_FOUND (retryable node capability)", statusCode: 404, wantCapability: true},
		// MAG-5248 item 6: a bare 413 is the node's own size limit, cannot serve here.
		{name: "HTTP 413 → NODE_REFUSED_REQUEST (retryable node capability)", statusCode: 413, wantCapability: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Mock upstream returns the chosen HTTP status with a JSON-RPC
			// body whose error.code is generic (-1) so ExtractJSONRPCErrorCode
			// resolves to -1 and the HTTP status digits become the only
			// signal the classifier has.
			mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.statusCode)
				w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"` + bareErrorMessage + `"}}`))
			}))
			defer mockServer.Close()

			ctx := context.Background()
			nodeUrl := common.NodeUrl{Url: mockServer.URL}

			directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
			require.NoError(t, err)

			sender := &DirectRPCRelaySender{
				directConnection: directConn,
				endpointName:     "test-http-status-prefix",
				chainFamily:      common.ChainFamilyEVM,
			}

			chainMessage := &mockChainMessage{
				requestData: []byte(`{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`),
				// Drive the call site into its hasError branch with the inert
				// message; this is what the classifier sees before prefixing.
				checkResponseError: func(_ []byte, _ int) (bool, string) {
					return true, bareErrorMessage
				},
			}

			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, tt.statusCode, result.StatusCode)
			assert.True(t, result.IsNodeError, "hasError branch must have fired")
			assert.Equal(t, tt.wantNonRetryable, result.IsNonRetryable,
				"HTTP %d with generic body code: removing the HTTP <status>: prefix at "+
					"direct_rpc_relay.go::sendJSONRPCRelay would regress this", tt.statusCode)
			assert.Equal(t, tt.wantCapability, result.IsNodeCapability,
				"HTTP %d with generic body code: removing the HTTP <status>: prefix at "+
					"direct_rpc_relay.go::sendJSONRPCRelay would regress this", tt.statusCode)
		})
	}
}

// TestDirectRPCRelaySender_HTTPStatusPrefixSkippedOn2xx pins the guard at
// direct_rpc_relay.go::sendJSONRPCRelay: only non-2xx responses get the
// "HTTP <status>: " prefix. An always-prefix change would silently re-route
// 2xx JSON-RPC node errors through HTTP matchers and break the registry
// contract for body-code classification.
func TestDirectRPCRelaySender_HTTPStatusPrefixSkippedOn2xx(t *testing.T) {
	const bareErrorMessage = "upstream returned error"

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"` + bareErrorMessage + `"}}`))
	}))
	defer mockServer.Close()

	ctx := context.Background()
	nodeUrl := common.NodeUrl{Url: mockServer.URL}

	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)

	sender := &DirectRPCRelaySender{
		directConnection: directConn,
		endpointName:     "test-http-status-prefix-2xx",
		chainFamily:      common.ChainFamilyEVM,
	}

	chainMessage := &mockChainMessage{
		requestData: []byte(`{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`),
		checkResponseError: func(_ []byte, _ int) (bool, string) {
			return true, bareErrorMessage
		},
	}

	result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, 200, result.StatusCode)
	assert.True(t, result.IsNodeError)
	// HTTP 200 + generic body code (-1) + inert message → no matcher fires →
	// RouterErrorUnknown → IsNonRetryable=false. An "always-prefix" regression
	// would inject "HTTP 200: ..." into the classifier message, which is
	// harmless today but documents that 2xx responses must not be reclassified
	// through HTTP-status matchers.
	assert.False(t, result.IsNonRetryable,
		"2xx responses must not be classified via HTTP-status matchers")
}

// TestDirectRPCRelaySender_HTTPStatusOverridesRetryableBodyCode_MAG1870 covers
// the gap MAG-1666 left behind: an upstream that returns HTTP 4xx alongside a
// proper JSON-RPC envelope whose error.code is a REGISTERED RETRYABLE code
// (e.g. -32603 → RouterErrorNodeInternalError, -32000 → RouterErrorNodeServerError).
//
// The previous fix prepended "HTTP <status>: " to the classifier message so a
// substring matcher (HTTPStatusContains) could fire. But matcher iteration is
// "code-based first, message-based second" — so when the body's error.code is
// a registered code, CodeEquals matches first and HTTPStatusContains never
// runs. The router sees IsNonRetryable=false and retries, even though the
// HTTP layer said 413 (non-retryable).
//
// The fix escalates only when the HTTP status is non-retryable in the
// registry. MAG-2771 made 401, 404 and 405 retryable — a node's claim about its
// own credentials, routes and verbs, which another provider may not share — so
// for those the second pass now agrees with the body code and the request goes
// to another provider. Since MAG-5248 item 6 a 413 is retryable too, so no
// status escalates. The second pass used to mark a 401, 404 or 405 as the
// node's refusal (IsNodeCapability), which kept a blaming body code out of the
// availability score; since MAG-5248 round 5 it takes nothing from the status
// but terminality. A 401 stays out of the score as a refusal, by its status; a
// 404, 405 or 413 whose body a row reads follows the row, and -32603 is the
// node's fault (rulebook Part I, "Which decides the class": a well-formed error's
// code and message decide "whatever the HTTP status"). A body no row reads, or
// one a row reads as the node's capability, still stays out.
//
// The MAG-1666 test (TestDirectRPCRelaySender_HTTPStatusPrefixReachesClassifier_MAG1666)
// uses error.code=-1 specifically to dodge code matchers, which is why it
// passes but doesn't catch the production case.
func TestDirectRPCRelaySender_HTTPStatusOverridesRetryableBodyCode_MAG1870(t *testing.T) {
	tests := []struct {
		name             string
		statusCode       int
		bodyCode         int // a REGISTERED retryable code in genericErrorMappings[JsonRPC]
		wantNonRetryable bool
		// wantScored: the reply counts against the endpoint's availability.
		wantScored bool
	}{
		// A 413 was the override's case: a terminal status over a retryable body code. Since MAG-5248
		// item 6 a 413 is the node's own size limit, retryable, so nothing escalates; the body's
		// -32603 decides, and blames the node (round 5).
		{name: "HTTP 413 + body -32603", statusCode: 413, bodyCode: -32603, wantScored: true},
		// MAG-2771: 401, 404 and 405 are the node's refusal and retryable, so nothing escalates
		// and the request goes to another provider. HTTP 401 was named in the duplicate MAG-1858
		// and is covered because the same simulator test cluster hits it. A 401 is a refusal of the
		// router whatever the body: not scored.
		{name: "HTTP 401 + body -32603 (NODE_UNAUTHORIZED, retryable)", statusCode: 401, bodyCode: -32603},
		// A 404 or 405 whose body -32603 reads: the node's fault, scored (MAG-5248 round 5).
		{name: "HTTP 404 + body -32603 (NODE_INTERNAL_ERROR)", statusCode: 404, bodyCode: -32603, wantScored: true},
		{name: "HTTP 405 + body -32603", statusCode: 405, bodyCode: -32603, wantScored: true},
		// No row reads -32000 with this text: the 404 decides, the node cannot serve it here.
		{name: "HTTP 404 + body -32000 (no row reads it)", statusCode: 404, bodyCode: -32000},
		// -32601 is NODE_METHOD_NOT_FOUND, retryable since MAG-2771, so the second pass runs and
		// the 404 agrees with it: the node's capability, not scored.
		{name: "HTTP 404 + body -32601 (NODE_METHOD_NOT_FOUND, retryable)", statusCode: 404, bodyCode: -32601},
	}

	// Sanity-pin the discriminator: each body code must classify as RETRYABLE
	// on its own (no HTTP prefix). If a future change makes -32603 / -32000
	// non-retryable in the registry, this test's premise dissolves and the
	// assertion below would pass for the wrong reason.
	for _, bodyCode := range []int{-32603, -32000} {
		require.False(t,
			common.IsNonRetryableNodeErrorWithContext(
				common.ChainFamilyEVM, common.TransportJsonRPC,
				bodyCode, "primary repeatedly errors"),
			"body code %d must be retryable on its own — otherwise this test cannot prove the HTTP status flipped the verdict",
			bodyCode)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errMsg := "primary repeatedly errors"
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":"%s"}}`, tt.bodyCode, errMsg)

			mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.statusCode)
				w.Write([]byte(body))
			}))
			defer mockServer.Close()

			ctx := context.Background()
			nodeUrl := common.NodeUrl{Url: mockServer.URL}

			directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
			require.NoError(t, err)

			sender := &DirectRPCRelaySender{
				directConnection: directConn,
				endpointName:     "test-http-status-overrides-body-code",
				chainFamily:      common.ChainFamilyEVM,
			}

			chainMessage := &mockChainMessage{
				requestData: []byte(`{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`),
				// Mirror what the real CheckResponseError extracts from a
				// proper JSON-RPC error envelope: hasError=true, message =
				// error.message. Crucially the bareErrorMessage MUST NOT
				// contain "404"/"405"/"413" — otherwise the substring
				// matcher could fire on the raw message and mask the bug.
				checkResponseError: func(_ []byte, _ int) (bool, string) {
					return true, errMsg
				},
			}

			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, tt.statusCode, result.StatusCode)
			assert.True(t, result.IsNodeError, "hasError branch must have fired")
			assert.Equal(t, tt.wantNonRetryable, result.IsNonRetryable,
				"HTTP %d with body code %d: a terminal HTTP status must not be masked by a "+
					"retryable body code, and a retryable one must not be made terminal",
				tt.statusCode, tt.bodyCode)
			assert.Equal(t, tt.wantScored, shouldFailSessionForResult(nil, result),
				"HTTP %d with body code %d: scored against the endpoint's availability", tt.statusCode, tt.bodyCode)
			assert.False(t, result.IsNodeCapability && result.IsNodeAtFault,
				"HTTP %d with body code %d: the node's capability and its fault at once", tt.statusCode, tt.bodyCode)
		})
	}
}

func TestDirectRPCRelaySender_SendDirectRelay_BatchRequest(t *testing.T) {
	// Create mock JSON-RPC server that handles batch requests
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify request format
		assert.Equal(t, "POST", r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		// Read and verify incoming request is a valid batch (JSON array)
		body := make([]byte, r.ContentLength)
		r.Body.Read(body)

		// Verify it's a JSON array (batch request starts with '[')
		assert.Equal(t, byte('['), body[0], "Batch request should start with '['")

		// Return mock batch JSON-RPC response (array of results)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`[
			{"jsonrpc":"2.0","id":1,"result":"0x12a7b5c"},
			{"jsonrpc":"2.0","id":2,"result":"0x2fe3f504c5cf346076d"}
		]`))
	}))
	defer mockServer.Close()

	// Create direct RPC connection
	ctx := context.Background()
	nodeUrl := common.NodeUrl{Url: mockServer.URL}

	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)
	require.NotNil(t, directConn)

	// Batch request JSON (array of two requests)
	batchRequestJSON := []byte(`[
		{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1},
		{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000000","latest"],"id":2}
	]`)

	// Create DirectRPCRelaySender with original request data (critical for batch support)
	sender := &DirectRPCRelaySender{
		directConnection:    directConn,
		endpointName:        "test-batch-endpoint",
		originalRequestData: batchRequestJSON, // This preserves the batch request
	}

	// Create mock batch chain message
	chainMessage := createMockBatchChainMessage(t, batchRequestJSON)

	// Send relay
	result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)

	// Verify results
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.NotNil(t, result.Reply)
	assert.NotNil(t, result.Reply.Data)
	assert.True(t, result.Finalized)
	assert.Equal(t, 200, result.StatusCode)

	// Verify response data is a batch response (contains both results)
	responseStr := string(result.Reply.Data)
	assert.Contains(t, responseStr, "0x12a7b5c", "Should contain eth_blockNumber result")
	assert.Contains(t, responseStr, "0x2fe3f504c5cf346076d", "Should contain eth_getBalance result")
	assert.Equal(t, byte('['), result.Reply.Data[0], "Batch response should start with '['")
}

func TestDirectRPCSession_IsDirectRPC(t *testing.T) {
	// This test verifies that IsDirectRPC() correctly identifies direct RPC sessions

	// Create mock JSON-RPC server
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0xabc"}`))
	}))
	defer mockServer.Close()

	// Create direct RPC connection
	ctx := context.Background()
	nodeUrl := common.NodeUrl{Url: mockServer.URL}

	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeUrl, 5, "")
	require.NoError(t, err)

	// Create parent ProviderSessions with endpoint
	cswp := &routersession.ProviderSessions{
		PublicAddress: "test-direct-endpoint",
		PairingEpoch:  100,
		Endpoints: []*routersession.Endpoint{
			{
				NetworkAddress:    mockServer.URL,
				Enabled:           true,
				DirectConnections: []routersession.DirectRPCConnection{directConn},
			},
		},
	}

	// Create DirectRPCSessionConnection (smart router session)
	session := &routersession.SingleSession{
		Parent: cswp,
		Connection: &routersession.DirectRPCSessionConnection{
			DirectConnection: directConn,
			EndpointAddress:  mockServer.URL,
		},
	}

	// Verify session is recognized as direct RPC
	assert.True(t, session.IsDirectRPC())

	// Verify GetDirectConnection works
	conn, ok := session.GetDirectConnection()
	assert.True(t, ok)
	assert.Equal(t, directConn, conn)

	// NOTE: Full relayInnerDirect test would require:
	// - Mock RPCSmartRouterServer with chainParser, metrics, etc.
	// - This is covered by the end-to-end tests
}

// createMockChainMessage creates a mock ChainMessage for testing
// This is a simplified mock - real implementation would use chainlibtest.CreateChainLibMocks
func createMockChainMessage(t *testing.T, requestData string) chainlib.ChainMessage {
	t.Helper()

	// For now, return a basic mock that implements the minimal interface
	// In real integration tests, use chainlibtest.CreateChainLibMocks
	return &mockChainMessage{
		requestData: []byte(requestData),
	}
}

// createMockRESTChainMessage creates a mock ChainMessage configured for the
// REST API interface with a GET request to the given path. Used by tests that
// exercise sendRESTRelay (e.g. transport-level malformed detection).
func createMockRESTChainMessage(t *testing.T, path string) chainlib.ChainMessage {
	t.Helper()
	return &mockChainMessage{
		apiInterface: "rest",
		httpMethod:   "GET",
		rpcMessage:   &rpcInterfaceMessages.RestMessage{Path: path},
	}
}

// createMockBatchChainMessage creates a mock ChainMessage for batch requests
func createMockBatchChainMessage(t *testing.T, requestData []byte) chainlib.ChainMessage {
	t.Helper()

	// Return a mock chain message with batch API name
	return &mockChainMessage{
		requestData: requestData,
		api: &spectypes.Api{
			Name: "eth_blockNumber&eth_getBalance", // Batch request combined API name
		},
	}
}

type mockChainMessage struct {
	requestData []byte
	api         *spectypes.Api
	// apiInterface defaults to "jsonrpc" — set to "rest" / "grpc" to route
	// through the corresponding sendXXXRelay branch in direct_rpc_relay.go.
	apiInterface string
	// httpMethod is surfaced as ApiCollection.CollectionData.Type, which the
	// REST path consults; only meaningful when apiInterface == "rest".
	httpMethod string
	// headers are surfaced as ApiCollection.Headers, the spec's header directives;
	// the reply path keeps the pass_reply / pass_both ones (MAG-3104).
	headers []*spectypes.Header
	// rpcMessage, when non-nil, replaces the default mockGenericMessage —
	// REST tests need a real *RestMessage so the path/body extraction works.
	rpcMessage rpcInterfaceMessages.GenericMessage
	// checkResponseError, when non-nil, overrides the default (false, "") so
	// tests can drive the call site's hasError branch with a custom message.
	checkResponseError func(data []byte, httpStatusCode int) (bool, string)
	// requestedBlock is returned by RequestedBlock(); defaults to 0. Set to
	// spectypes.LATEST_BLOCK for a latest-requesting method, or a concrete height for a
	// historical request (used by the MAG-2159 tip-eligibility tests).
	requestedBlock int64
	// parseDirective is returned by GetParseDirective(); the nil default preserves
	// the "no spec parsing" behaviour older tests rely on.
	parseDirective *spectypes.ParseDirective
	// parseDirectiveCalls counts GetParseDirective() calls. The MAG-2557 size-guard
	// tests read it to prove extraction bailed out before touching the parse
	// machinery — the return value alone can't tell a skip from a failed parse.
	parseDirectiveCalls int
	// rpcMessageCalls counts GetRPCMessage() calls: a parse starts by asking for the
	// message to format the reply with, so 0 says no parse was started.
	rpcMessageCalls int
}

func (m *mockChainMessage) GetRPCMessage() rpcInterfaceMessages.GenericMessage {
	m.rpcMessageCalls++
	if m.rpcMessage != nil {
		return m.rpcMessage
	}
	return &mockGenericMessage{data: m.requestData}
}

func (m *mockChainMessage) GetApi() *spectypes.Api {
	if m.api == nil {
		return &spectypes.Api{Name: "eth_blockNumber"}
	}
	return m.api
}

func (m *mockChainMessage) CheckResponseError(data []byte, httpStatusCode int) (bool, string) {
	if m.checkResponseError != nil {
		return m.checkResponseError(data, httpStatusCode)
	}
	return false, ""
}

func (m *mockChainMessage) GetApiCollection() *spectypes.ApiCollection {
	iface := m.apiInterface
	if iface == "" {
		iface = "jsonrpc"
	}
	return &spectypes.ApiCollection{
		CollectionData: spectypes.CollectionData{
			ApiInterface: iface,
			Type:         m.httpMethod,
		},
		Headers: m.headers,
	}
}

// Implement remaining ChainMessage interface methods (stubs for testing)
func (m *mockChainMessage) SubscriptionIdExtractor(reply *rpcclient.JsonrpcMessage) string { return "" }

func (m *mockChainMessage) RequestedBlock() (latest int64, earliest int64) {
	return m.requestedBlock, m.requestedBlock
}

func (m *mockChainMessage) UpdateLatestBlockInMessage(latestBlock int64, modifyContent bool) bool {
	return false
}
func (m *mockChainMessage) AppendHeader(metadata []pairingtypes.Metadata) {}
func (m *mockChainMessage) GetExtensions() []*spectypes.Extension         { return nil }
func (m *mockChainMessage) GetUnavailableExtensions() []string            { return nil }
func (m *mockChainMessage) OverrideExtensions(extensionNames []string, extensionParser *extensionslib.ExtensionParser) {
}
func (m *mockChainMessage) DisableErrorHandling()                               {}
func (m *mockChainMessage) TimeoutOverride(...time.Duration) time.Duration      { return 0 }
func (m *mockChainMessage) GetForceCacheRefresh() bool                          { return false }
func (m *mockChainMessage) SetForceCacheRefresh(force bool) bool                { return false }
func (m *mockChainMessage) GetRawRequestHash() ([]byte, error)                  { return m.requestData, nil }
func (m *mockChainMessage) GetRequestedBlocksHashes() []string                  { return nil }
func (m *mockChainMessage) UpdateEarliestInMessage(incomingEarliest int64) bool { return false }
func (m *mockChainMessage) SetExtension(extension *spectypes.Extension)         {}
func (m *mockChainMessage) GetUsedDefaultValue() bool                           { return false }
func (m *mockChainMessage) GetParseDirective() *spectypes.ParseDirective {
	m.parseDirectiveCalls++
	return m.parseDirective
}
func (m *mockChainMessage) IsBatch() bool             { return false }
func (m *mockChainMessage) HasBlocklessElement() bool { return false }

type mockGenericMessage struct {
	data []byte
}

func (m *mockGenericMessage) GetHeaders() []pairingtypes.Metadata {
	return []pairingtypes.Metadata{}
}

func (m *mockGenericMessage) DisableErrorHandling() {}

func (m *mockGenericMessage) GetParams() interface{} {
	return nil
}

// ==================== Block Extraction Tests ====================

// TestExtractLatestBlockFromEVMResponse tests EVM-specific block extraction
func TestExtractBlockHeightFromEVMResponse(t *testing.T) {
	tests := []struct {
		name         string
		responseData []byte
		method       string
		expected     int64
	}{
		{
			name:         "eth_blockNumber - hex string",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x12a7b5c"}`),
			method:       "eth_blockNumber",
			expected:     19561308, // 0x12a7b5c in decimal
		},
		{
			name:         "eth_getBlockByNumber - block object",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":{"number":"0x100","hash":"0xabc"}}`),
			method:       "eth_getBlockByNumber",
			expected:     256, // 0x100 in decimal
		},
		{
			name:         "eth_getBlockByHash - block object",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":{"number":"0xff","hash":"0xdef"}}`),
			method:       "eth_getBlockByHash",
			expected:     255, // 0xff in decimal
		},
		{
			name:         "eth_getTransactionReceipt - receipt object",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":{"blockNumber":"0x200","transactionHash":"0x123"}}`),
			method:       "eth_getTransactionReceipt",
			expected:     512, // 0x200 in decimal
		},
		{
			name:         "eth_getLogs - logs array",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":[{"blockNumber":"0x300","logIndex":"0x0"}]}`),
			method:       "eth_getLogs",
			expected:     768, // 0x300 in decimal
		},
		{
			name:         "unknown method - returns 0",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x12345"}`),
			method:       "eth_call",
			expected:     0,
		},
		{
			name:         "invalid JSON - returns 0",
			responseData: []byte(`not json`),
			method:       "eth_blockNumber",
			expected:     0,
		},
		{
			name:         "null result - returns 0",
			responseData: []byte(`{"jsonrpc":"2.0","id":1,"result":null}`),
			method:       "eth_getBlockByNumber",
			expected:     0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := extractBlockHeightFromEVMResponse(tt.responseData, tt.method)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// TestExtractBlockHeightFromJSONResponse_Tendermint tests Tendermint-specific block extraction
// Note: This tests the fallback behavior when parse directive is nil
func TestExtractBlockHeightFromJSONResponse_WithoutParseDirective(t *testing.T) {
	// Create a mock chain message without parse directive (simulating Tendermint without spec)
	mockMsg := &mockChainMessage{
		api: &spectypes.Api{Name: "status"},
	}

	// Tendermint status response - without spec-driven parsing, returns 0 (fallback)
	// This is expected behavior - Tendermint methods need spec parsing to extract blocks
	responseData := []byte(`{"jsonrpc":"2.0","id":1,"result":{"sync_info":{"latest_block_height":"12345"}}}`)
	result := extractBlockHeightFromJSONResponse(responseData, mockMsg)

	// Without parse directive, Tendermint methods will return 0 (needs spec for proper parsing)
	// This test verifies the fallback behavior doesn't crash
	assert.Equal(t, int64(0), result, "Without parse directive, Tendermint should fallback gracefully")
}

// TestExtractBlockHeightFromJSONResponse_EVMFallback tests EVM fallback when no parse directive
func TestExtractBlockHeightFromJSONResponse_EVMFallback(t *testing.T) {
	// Create mock chain message without parse directive but with EVM method
	mockMsg := &mockChainMessage{
		api: &spectypes.Api{Name: "eth_blockNumber"},
	}

	// EVM eth_blockNumber response
	responseData := []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1000"}`)
	result := extractBlockHeightFromJSONResponse(responseData, mockMsg)

	// Should fallback to EVM-specific parsing
	assert.Equal(t, int64(4096), result, "EVM methods should work via fallback parsing")
}

// solanaGetBlockReplyWithTxs builds a jsonParsed-shaped Solana getBlock reply with txCount
// transactions: the header fields, blockhash among them, followed by the transactions array
// that makes a real block 2-7 MB.
func solanaGetBlockReplyWithTxs(txCount int) []byte {
	var b strings.Builder
	b.WriteString(`{"jsonrpc":"2.0","id":1,"result":{"blockHeight":331234567,"blockTime":1758700000,` +
		`"blockhash":"5Q7xZr8k2mDsV9cWb3hJfLqE1nTa6YpRuKoG4iXzBv2N","parentSlot":353000000,"transactions":[`)
	for i := 0; i < txCount; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"meta":{"err":null,"fee":5000,"postBalances":[1,2,3],"preBalances":[1,2,3],`+
			`"logMessages":["Program 11111111111111111111111111111111 invoke [1]","Program 11111111111111111111111111111111 success"]},`+
			`"transaction":{"accountKeys":[{"pubkey":"Acc%d","signer":true,"source":"transaction","writable":true}],"signatures":["sig%d"]},"version":0}`, i, i)
	}
	b.WriteString(`]}}`)
	return []byte(b.String())
}

// extractGRPCBlockWithoutDescriptor runs the gRPC extractor with a message that holds no method
// descriptor: the skips these tests pin come before the reply is formatted.
func extractGRPCBlockWithoutDescriptor(data []byte, chainMessage chainlib.ChainMessage) int64 {
	return extractBlockHeightFromGRPCResponse(data, chainMessage, &rpcInterfaceMessages.GrpcMessage{})
}

// TestBlockExtractionSkipsHashRule pins that neither extractor runs a GET_BLOCK_BY_NUM rule
// as a height parse. That rule reads a block hash (it exists for the chain tracker's
// hash-of-block-N lookup), so the parse could only fail, and it failed only after decoding
// the whole reply: on a Solana getBlock, the largest reply the chain serves, that was 33 ms
// and 786k allocations per 5 MB block for a result that was always 0.
//
// The assertion is the work done, not the returned height, for the reason
// TestBlockExtractionResponseSizeGuard gives: 0 is returned both when the parse is skipped
// and when it runs and fails. For JSON-RPC that is rpcMessageCalls: the parse reads one field
// by path and allocates little, so the allocation count alone would not show it.
func TestBlockExtractionSkipsHashRule(t *testing.T) {
	hashRuleMsg := func(apiName string, hashField string) *mockChainMessage {
		return &mockChainMessage{
			api:        &spectypes.Api{Name: apiName},
			rpcMessage: &rpcInterfaceMessages.JsonrpcMessage{},
			parseDirective: &spectypes.ParseDirective{
				FunctionTag: spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM,
				ApiName:     apiName,
				ResultParsing: spectypes.BlockParser{
					ParserArg:  []string{"0", hashField},
					ParserFunc: spectypes.PARSER_FUNC_PARSE_CANONICAL,
				},
			},
		}
	}
	reply := solanaGetBlockReplyWithTxs(500)

	extractors := []struct {
		name    string
		extract func([]byte, chainlib.ChainMessage) int64
	}{
		{"grpc", extractGRPCBlockWithoutDescriptor},
		{"jsonrpc", extractBlockHeightFromJSONResponse},
	}
	for _, extractor := range extractors {
		t.Run(extractor.name+"/hash rule is not run over the reply", func(t *testing.T) {
			msg := hashRuleMsg("getBlock", "blockhash")
			var got int64
			allocs := testing.AllocsPerRun(5, func() { got = extractor.extract(reply, msg) })

			assert.Equal(t, int64(0), got)
			assert.Zero(t, msg.rpcMessageCalls, "a GET_BLOCK_BY_NUM rule must not start a parse")
			// A decode of this 500-transaction reply allocates tens of thousands of objects;
			// the skip allocates only the debug log's attributes.
			assert.Less(t, allocs, float64(100),
				"a GET_BLOCK_BY_NUM rule reads a hash and must not decode the reply to find it")
		})
	}

	// The skip must not cost a height the router gets today. eth_getBlockByNumber carries a
	// GET_BLOCK_BY_NUM rule too (reading result.hash); its height always came from the EVM
	// fallback, and still does.
	t.Run("jsonrpc/eth_getBlockByNumber still yields its number", func(t *testing.T) {
		msg := hashRuleMsg("eth_getBlockByNumber", "hash")
		data := []byte(`{"jsonrpc":"2.0","id":1,"result":{"number":"0x10","hash":"0x` + strings.Repeat("ab", 32) + `"}}`)

		assert.Equal(t, int64(16), extractBlockHeightFromJSONResponse(data, msg))
	})

	// A rule that reads a height is untouched: Solana's GET_BLOCKNUM rule on
	// getLatestBlockhash still parses result.context.slot.
	t.Run("jsonrpc/a height rule still parses", func(t *testing.T) {
		msg := &mockChainMessage{
			api:        &spectypes.Api{Name: "getLatestBlockhash"},
			rpcMessage: &rpcInterfaceMessages.JsonrpcMessage{},
			parseDirective: &spectypes.ParseDirective{
				FunctionTag: spectypes.FUNCTION_TAG_GET_BLOCKNUM,
				ApiName:     "getLatestBlockhash",
				ResultParsing: spectypes.BlockParser{
					ParserArg:  []string{"0", "context", "slot"},
					ParserFunc: spectypes.PARSER_FUNC_PARSE_CANONICAL,
				},
			},
		}
		data := []byte(`{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":353000123},"value":{"blockhash":"abc","lastValidBlockHeight":1}}}`)

		assert.Equal(t, int64(353000123), extractBlockHeightFromJSONResponse(data, msg))
	})
}

// TestBlockExtractionResponseSizeGuard covers the per-transport caps on block-height
// extraction. MAG-2557 gave the gRPC path a cap (it had none, so an oversized response was
// unmarshalled into a dynamic.Message, re-marshalled to JSON and copied); the JSON-RPC path
// carries the 1 MiB cap it had before MAG-2557 folded both into one.
//
// The assertion is parseDirectiveCalls, not the returned height. Extraction returns 0
// whether it skipped the response or parsed it and found nothing, so the return value
// alone cannot distinguish a guard that fired from one that never existed — a call
// count of 0 proves the function bailed out before reaching the parse machinery.
func TestBlockExtractionResponseSizeGuard(t *testing.T) {
	// A parse directive has to be present for the "guard did not fire" arm to be
	// meaningful: without one, extraction returns early for its own reasons.
	newMsg := func() *mockChainMessage {
		return &mockChainMessage{
			api:            &spectypes.Api{Name: "cosmos.base.tendermint.v1beta1.Service/GetLatestBlock"},
			parseDirective: &spectypes.ParseDirective{},
		}
	}

	extractors := []struct {
		name    string
		extract func([]byte, chainlib.ChainMessage) int64
		limit   int
	}{
		{"grpc", extractGRPCBlockWithoutDescriptor, maxGRPCResponseSizeForBlockExtraction},
		{"jsonrpc", extractBlockHeightFromJSONResponse, maxJSONRPCResponseSizeForBlockExtraction},
	}

	for _, extractor := range extractors {
		t.Run(extractor.name+"/over cap is skipped without parsing", func(t *testing.T) {
			msg := newMsg()
			oversized := make([]byte, extractor.limit+1)

			assert.Equal(t, int64(0), extractor.extract(oversized, msg))
			assert.Zero(t, msg.parseDirectiveCalls,
				"response over the %d byte cap must be skipped before any parsing work",
				extractor.limit)
		})

		// Boundary: the guard is `>`, so a response of exactly the cap still parses.
		// Pinning this keeps a later refactor from silently turning it into `>=` and
		// dropping block tracking for responses that are within budget.
		t.Run(extractor.name+"/exactly at cap still parses", func(t *testing.T) {
			msg := newMsg()
			atCap := make([]byte, extractor.limit)

			// The payload is zero bytes, so parsing yields no height — the point is
			// that extraction was attempted at all.
			extractor.extract(atCap, msg)
			assert.NotZero(t, msg.parseDirectiveCalls,
				"response exactly at the cap must not be skipped")
		})
	}

	// On gRPC the biggest response IS the tip: GetLatestBlock returns the whole block. A cap
	// below the chain's consensus block.max_bytes fires only on full blocks, during
	// congestion, silently, exactly when tip accuracy matters most. Tendermint's default
	// max_bytes is the ceiling to clear.
	t.Run("grpc cap clears the consensus block ceiling", func(t *testing.T) {
		const tendermintDefaultMaxBytes = 22020096 // 21 MB, Tendermint's default block.max_bytes
		assert.Greater(t, maxGRPCResponseSizeForBlockExtraction, tendermintDefaultMaxBytes,
			"gRPC block-extraction cap must exceed the largest block a chain can legally produce")
	})

	// The other half of the gRPC sizing claim: a cap at the transport's own receive limit
	// could never fire, because gRPC refuses to decode a message above it before extraction
	// is reached. Pinning strict inequality keeps "just reuse the overall limit" from turning
	// the guard into a branch no input can take.
	t.Run("grpc cap stays below the transport receive limit", func(t *testing.T) {
		assert.Less(t, maxGRPCResponseSizeForBlockExtraction, common.GRPCMaxCallRecvMsgSize,
			"a cap at or above MaxCallRecvMsgSize is unreachable — the transport rejects first")
	})
}
