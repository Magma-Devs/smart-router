package chainlib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/valyala/fasthttp"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// jsonRPCRouterReplyLeaks are words no router reply on JSON-RPC or Tendermint RPC may carry
// (MAG-5247): provider names, a node's address and key, the transport's own words, and the router's
// internal text (a Go type, the old envelope's field names).
var jsonRPCRouterReplyLeaks = []string{
	"provider-name-alpha", "provider-name-beta", "node.example.com", "SECRETKEY", "203.0.113.7",
	"connection refused", "dial tcp", "DNS", "rpcInterfaceMessages", "JsonrpcMessage", "Error_GUID", "ErrMsg",
	"PROTOCOL_CONNECTION_REFUSED", "router_error_code",
}

// providerNamedError is a relay error whose own text names the router's providers and a node's url,
// as GetSessions' and the transport's errors do.
func providerNamedError(marker error) error {
	return utils.FormatError("relay failed", marker,
		utils.LogAttr("validProviders", []string{"provider-name-alpha", "provider-name-beta"}),
		utils.LogAttr("url", "https://node.example.com/v2/SECRETKEY"),
		utils.LogAttr("cause", "dial tcp 203.0.113.7:443: connection refused"))
}

// parsingWith is a send hook that answers a request the way SendRelay does when parser refuses it:
// the parser's own error, before any provider is asked.
func parsingWith(parser ChainParser) func(relayCall) (*common.RelayResult, error) {
	return func(call relayCall) (*common.RelayResult, error) {
		_, err := parser.ParseMsg(call.url, []byte(call.req), call.connectionType, nil, extensionslib.ExtensionInfo{})
		if err == nil {
			err = errors.New("the test request parsed")
		}
		return nil, err
	}
}

// askedProvider is a failed relay's result that names a provider in Router-Provider-Address, as every
// result does once an attempt went out, with status as its status code (0 for none).
func askedProvider(status int) *common.RelayResult {
	return &common.RelayResult{StatusCode: status, Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{
		{Name: common.PROVIDER_ADDRESS_HEADER_NAME, Value: "provider-name-alpha"},
	}}}
}

// MAG-5247, one case per row of the ticket's table, on the JSON-RPC listener, the Tendermint RPC
// listener's POST and its GET: the HTTP status, the code, the id (the caller's; null for a batch and a
// body with none; -1 for a Tendermint GET), Router-Guid equal to error.data.guid, router_error in
// error.data, and no provider name, address, transport or internal text in the body, in plain and in
// masked mode. Before MAG-5247 these were -32000 (Tendermint: 555) with the error's own text, a 500
// for a refusal, a 429 for a batch over the limit, and 200 with id -1 for a body that is not JSON.
func TestJSONRPCRouterReplies_EachRowOfTheTable(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	previousLimit := MaxBatchRequestSize
	MaxBatchRequestSize = 2
	t.Cleanup(func() { MaxBatchRequestSize = previousLimit })

	jsonRPCParser, err := NewJrpcChainParser()
	require.NoError(t, err)
	tendermintParser, err := NewTendermintRpcChainParser()
	require.NoError(t, err)

	const single = `{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}`
	const batch = `[{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":8,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":9,"method":"eth_gasPrice","params":[]}]`
	noAnswer := func(timedOut bool) *common.RelayResult {
		status := http.StatusBadGateway
		if timedOut {
			status = http.StatusGatewayTimeout
		}
		return &common.RelayResult{StatusCode: status, ClientFacing: &common.ClientFacingError{
			TimedOut: timedOut, Timeout: 10 * time.Second,
			RouterErrorCode: common.RouterErrorConnectionRefused.Code, RouterErrorName: common.RouterErrorConnectionRefused.Name,
		}}
	}

	rows := []struct {
		name string
		// body is the request a POST sends; parse answers it with the listener's parser, else send.
		body   string
		parse  bool
		result *common.RelayResult
		err    error
		status int
		code   int
		// postID is the reply's id over POST; a Tendermint GET's is always -1.
		postID   string
		sentence string
	}{
		{name: "body is not JSON", body: `{"jsonrpc":"2.0","id":7,`, parse: true, status: 400, code: -32700, postID: "null", sentence: "Parse error: the request body is not valid JSON."},
		{name: "body is JSON but no request", body: `123`, parse: true, status: 400, code: RouterReplyRequestRefused.Code, postID: "null", sentence: "The request body is not a JSON-RPC request object or a batch of them."},
		{name: "empty batch", body: `[]`, parse: true, status: 400, code: RouterReplyRequestRefused.Code, postID: "null", sentence: "The batch is empty."},
		{name: "a request that names no method", body: `{"jsonrpc":"2.0","id":7}`, parse: true, status: 400, code: RouterReplyRequestRefused.Code, postID: "7", sentence: "Every request must name a method."},
		{name: "batch over the size limit", body: batch, parse: true, status: 400, code: RouterReplyRequestRefused.Code, postID: "null", sentence: "The batch holds more requests than the 2 the router accepts in one batch: split it."},
		{name: "disabled method", body: single, err: providerNamedError(common.APIDisabledError), status: 400, code: RouterReplyRequestRefused.Code, postID: "7", sentence: "This API is disabled on this router."},
		{name: "batch whose requests need different add-ons", body: single, err: providerNamedError(ErrBatchSpansAddOns), status: 400, code: RouterReplyRequestRefused.Code, postID: "7", sentence: "The batch holds requests that need different add-ons: send them in separate requests."},
		{name: "unknown named provider", body: single, err: notConfiguredRelayError(), status: 400, code: RouterReplyRequestRefused.Code, postID: "7", sentence: "Selected provider is not configured."},
		// Part I R-C: REQUEST_REFUSED is 400 with its own code; main's 200 / -32601 is gone. A method
		// the spec does not list never gets here: it is relayed (jsonrpc_path_not_served_test.go).
		{name: "a request no collection of the spec takes", body: single, err: fmt.Errorf("wrapped: %w", common.APINotSupportedError), status: 400, code: RouterReplyRequestRefused.Code, postID: "7", sentence: "This path is not served."},
		{name: "a path no collection of the spec serves", body: single, err: &JSONRPCPathNotServedError{Served: []string{"/C/avax", "/C/rpc", "/P", "/X"}, err: common.APINotSupportedError}, status: 400, code: RouterReplyRequestRefused.Code, postID: "7", sentence: "This path is not served: send the request to one of /C/avax, /C/rpc, /P, /X."},
		{name: "pinned provider cannot be asked", body: single, err: providerNamedError(routersession.SelectedProviderUnavailableError), status: 500, code: RouterReplyProviderUnavailable.Code, postID: "7", sentence: "The selected provider cannot be asked."},
		{name: "no provider configured", body: single, err: providerNamedError(routersession.PairingListEmptyError), status: 503, code: RouterReplyNoProviders.Code, postID: "7", sentence: "No provider can serve this request."},
		{name: "no provider replied: refused", body: single, result: noAnswer(false), err: providerNamedError(errors.New("all providers failed")), status: 502, code: RouterReplyNoProviderAnswer.Code, postID: "7", sentence: "No provider answered this request."},
		{name: "no provider replied: timed out", body: single, result: noAnswer(true), err: providerNamedError(errors.New("all providers failed")), status: 504, code: RouterReplyNoProviderAnswer.Code, postID: "7", sentence: "No provider answered this request within 10s."},
		{name: "the router itself failed", body: single, err: providerNamedError(errors.New("unexpected")), status: 500, code: RouterReplyRouterFault.Code, postID: "7", sentence: "The router could not complete this request."},
		// Ruling 919-7, as on gRPC and REST: an empty pool is NO_PROVIDERS only when no provider was
		// asked; once one was, the request ran out of providers after an attempt.
		{name: "the pool empties after a provider was asked", body: single, result: askedProvider(0), err: providerNamedError(routersession.PairingListEmptyError), status: 502, code: RouterReplyNoProviderAnswer.Code, postID: "7", sentence: "No provider answered this request."},
		// The relay's verdict that every provider asked refused for rate, with no node answer to
		// forward (a 429 on a WebSocket handshake): the 429 is kept, never a 502.
		{name: "every provider asked refused for rate, nothing to forward", body: single, result: askedProvider(http.StatusTooManyRequests), err: providerNamedError(common.StatusCodeError429), status: 429, code: RouterReplyNoProviderAnswer.Code, postID: "7", sentence: everyProviderThrottledMessage},
	}
	requests := []struct {
		name, apiInterface, method string
		parser                     ChainParser
	}{
		{"jsonrpc POST", spectypes.APIInterfaceJsonRPC, http.MethodPost, jsonRPCParser},
		{"tendermintrpc POST", spectypes.APIInterfaceTendermintRPC, http.MethodPost, tendermintParser},
		{"tendermintrpc GET", spectypes.APIInterfaceTendermintRPC, http.MethodGet, tendermintParser},
	}
	for _, masked := range []string{"false", "true"} {
		for _, row := range rows {
			for _, req := range requests {
				if req.method == http.MethodGet && row.parse {
					continue // a GET carries no body to refuse
				}
				t.Run("masked="+masked+"/"+row.name+"/"+req.name, func(t *testing.T) {
					withMaskedErrors(t, masked)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					relay := &recordingRelaySender{send: answeringWith(row.result, row.err)}
					if row.parse {
						relay.send = parsingWith(req.parser)
					}
					addr := serveGoldenListener(t, ctx, req.apiInterface, relay)

					var body io.Reader
					path := "/"
					wantID := row.postID
					if req.method == http.MethodGet {
						path, wantID = "/status?height=7", "-1"
					} else {
						body = strings.NewReader(row.body)
					}
					httpReq, err := http.NewRequestWithContext(ctx, req.method, "http://"+addr+path, body)
					require.NoError(t, err)
					httpReq.Header.Set("Content-Type", "application/json")
					resp, err := http.DefaultClient.Do(httpReq)
					require.NoError(t, err)
					respBody, err := io.ReadAll(resp.Body)
					require.NoError(t, err)
					require.NoError(t, resp.Body.Close())

					require.Equal(t, row.status, resp.StatusCode, "%s", respBody)
					require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, resp.Header.Get(fiber.HeaderContentType))
					require.Equal(t, wantID, gjson.GetBytes(respBody, "id").Raw, "%s", respBody)
					require.Equal(t, int64(row.code), gjson.GetBytes(respBody, "error.code").Int(), "%s", respBody)
					require.Equal(t, row.sentence, gjson.GetBytes(respBody, "error.message").String(), "%s", respBody)
					guid := resp.Header.Get(common.GUID_HEADER_NAME)
					require.NotEmpty(t, guid, "every router reply carries Router-Guid")
					require.Equal(t, guid, gjson.GetBytes(respBody, "error.data.guid").String(), "%s", respBody)
					require.NotEmpty(t, gjson.GetBytes(respBody, "error.data.router_error").String(), "%s", respBody)
					require.NotContains(t, string(respBody), "-32000")
					for _, leak := range jsonRPCRouterReplyLeaks {
						require.NotContains(t, string(respBody), leak, "the reply names no provider, transport or internal text")
					}
				})
			}
		}
	}
}

// MAG-5247: a Tendermint GET has no id, so the router's reply carries "id": -1 and a code inside
// -32090..-32099 (Part I R-C), never the {"error": "..."} body or Tendermint's 555.
func TestJSONRPCRouterReplies_ATendermintGETIsAnsweredUnderIDMinusOne(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	relay := &recordingRelaySender{send: answeringWith(nil, providerNamedError(routersession.PairingListEmptyError))}
	addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceTendermintRPC, relay)

	resp, err := http.Get("http://" + addr + "/block?height=5")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode, "%s", body)
	require.Equal(t, "-1", gjson.GetBytes(body, "id").Raw, "%s", body)
	code := gjson.GetBytes(body, "error.code").Int()
	require.True(t, code >= -32099 && code <= -32090, "a router code: %s", body)
	require.Equal(t, "NO_PROVIDERS", gjson.GetBytes(body, "error.data.router_error").String(), "%s", body)
}

// MAG-5247: a request in a method the listener does not serve gets 405 with Allow and the router's
// REQUEST_REFUSED as a JSON-RPC error, Router-Guid and id null, on JSON-RPC (GET without a WebSocket
// upgrade, HEAD, PUT, PATCH, DELETE, a method the web framework does not know) and on Tendermint RPC
// (PUT, PATCH, DELETE, an unknown method). fiber answered with the plain text "Method Not Allowed",
// and an unknown method with a plain-text 400. Nothing is relayed.
func TestJSONRPCRouterReplies_AMethodTheListenerDoesNotServeIs405(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, listener := range []struct {
		apiInterface string
		methods      []string
		allow        string
	}{
		// TRACE got fiber's Allow of every method with a route (GET, HEAD, POST) before round 3.
		{spectypes.APIInterfaceJsonRPC, []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodTrace, "PROPFIND"}, "POST"},
		{spectypes.APIInterfaceTendermintRPC, []string{http.MethodPut, http.MethodPatch, http.MethodDelete, "PROPFIND"}, "GET, HEAD, POST"},
	} {
		relay := &recordingRelaySender{send: answeringWith(nil, nil)}
		addr := serveGoldenListener(t, ctx, listener.apiInterface, relay)
		for _, method := range listener.methods {
			t.Run(listener.apiInterface+"/"+method, func(t *testing.T) {
				req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+"/some/path", strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"m"}`))
				require.NoError(t, err)
				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())

				require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode, "%s", body)
				require.Equal(t, listener.allow, resp.Header.Get(fiber.HeaderAllow))
				require.NotEmpty(t, resp.Header.Get(common.GUID_HEADER_NAME))
				if method != http.MethodHead {
					requireJSONRPCRouterRefusal(t, resp.Header, body, method)
				}
				require.Empty(t, relay.sends(), "nothing is relayed")
			})
		}
	}
}

// MAG-5247: a request to the WebSocket path (/ws, /websocket) that is not a WebSocket upgrade is
// refused with REQUEST_REFUSED and Router-Guid, not the framework's bare 426 with "could not read".
// On JSON-RPC, whose listener serves POST alone, a GET or HEAD there is a method the listener does
// not serve: 405 with Allow: POST. On Tendermint RPC, which serves GET, a 405 whose Allow lists GET
// would contradict itself, so a GET or HEAD lacks only the upgrade: 426 Upgrade Required with
// Upgrade: websocket (2b r3 on #955: round 3 answered it 405 with Allow: GET, HEAD, POST). A method
// neither listener serves there stays 405 with the listener's Allow. Nothing is relayed.
func TestJSONRPCRouterReplies_TheWebSocketPathWithoutAnUpgradeIs405Or426(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, listener := range []struct {
		apiInterface, allow string
		getStatus           int
	}{
		{spectypes.APIInterfaceJsonRPC, "POST", http.StatusMethodNotAllowed},
		{spectypes.APIInterfaceTendermintRPC, "GET, HEAD, POST", http.StatusUpgradeRequired},
	} {
		relay := &recordingRelaySender{send: answeringWith(nil, nil)}
		addr := serveGoldenListener(t, ctx, listener.apiInterface, relay)
		for _, path := range []string{"/ws", "/websocket"} {
			for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut} {
				t.Run(listener.apiInterface+path+"/"+method, func(t *testing.T) {
					req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, nil)
					require.NoError(t, err)
					resp, err := http.DefaultClient.Do(req)
					require.NoError(t, err)
					body, err := io.ReadAll(resp.Body)
					require.NoError(t, err)
					require.NoError(t, resp.Body.Close())

					wantStatus := listener.getStatus
					if method == http.MethodPut {
						wantStatus = http.StatusMethodNotAllowed
					}
					require.Equal(t, wantStatus, resp.StatusCode, "%s", body)
					if wantStatus == http.StatusUpgradeRequired {
						require.Equal(t, "websocket", resp.Header.Get(fiber.HeaderUpgrade))
						require.Empty(t, resp.Header.Get(fiber.HeaderAllow), "a 426 lists no Allow")
					} else {
						require.Equal(t, listener.allow, resp.Header.Get(fiber.HeaderAllow))
					}
					require.NotEmpty(t, resp.Header.Get(common.GUID_HEADER_NAME))
					if method == http.MethodGet {
						requireJSONRPCRouterRefusal(t, resp.Header, body, path)
						require.Equal(t, "This path serves only WebSocket upgrades: an HTTP GET with Upgrade: websocket.", gjson.GetBytes(body, "error.message").String())
					}
					require.Empty(t, relay.sends(), "nothing is relayed")
				})
			}
		}
	}
}

// MAG-5247: the framework's catch-all says the router could not read the request only for a 400; any
// other 4xx is a request it read and refused.
func TestJSONRPCFrameworkErrorReply_SaysCouldNotReadOnlyForA400(t *testing.T) {
	app := fiber.New()
	fiberCtx := app.AcquireCtx(&fasthttp.RequestCtx{})
	defer app.ReleaseCtx(fiberCtx)
	require.Equal(t, "The router could not read this request.", jsonRPCFrameworkErrorReply(fiberCtx, fiber.ErrBadRequest).message)
	for _, err := range []*fiber.Error{fiber.ErrUpgradeRequired, fiber.ErrLengthRequired, fiber.ErrRequestTimeout, fiber.ErrNotFound} {
		reply := jsonRPCFrameworkErrorReply(fiberCtx, err)
		require.Equal(t, err.Code, reply.status, err.Message)
		require.Equal(t, RouterReplyRequestRefused, reply.code, err.Message)
		require.Equal(t, "The router refused this request.", reply.message, err.Message)
	}
}

// decodeRequestBody's refusals keep their status and sentence in the JSON-RPC reply.
func TestJSONRPCFrameworkErrorReply_RequestBodyRefusalsKeepTheirSentence(t *testing.T) {
	app := fiber.New()
	fiberCtx := app.AcquireCtx(&fasthttp.RequestCtx{})
	defer app.ReleaseCtx(fiberCtx)
	for _, refusal := range []*fiber.Error{errRequestBodyCodingUnsupported, errRequestBodyNotDecoded} {
		reply := jsonRPCFrameworkErrorReply(fiberCtx, refusal)
		require.Equal(t, refusal.Code, reply.status, refusal.Message)
		require.Equal(t, RouterReplyRequestRefused, reply.code, refusal.Message)
		require.Equal(t, refusal.Message, reply.message)
	}
}

// MAG-5247 (MAG-5061 item 1): a body over the size limit is the caller's to fix, so it gets 400 and
// REQUEST_REFUSED, not fiber's plain-text 413. The framework refuses on the Content-Length alone,
// before it reads any of the body, so the request is sent as its headers (sendRawHeaders).
func TestJSONRPCRouterReplies_ABodyOverTheSizeLimitIs400(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
		t.Run(apiInterface, func(t *testing.T) {
			relay := &recordingRelaySender{send: answeringWith(nil, nil)}
			addr := serveGoldenListener(t, ctx, apiInterface, relay)
			resp, body := sendRawHeaders(t, addr, fmt.Sprintf("POST / HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", addr, fiber.DefaultBodyLimit+1))

			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
			requireJSONRPCRouterRefusal(t, resp.Header, body)
			require.Equal(t, fmt.Sprintf("The request body is larger than the %d bytes the router accepts.", fiber.DefaultBodyLimit), gjson.GetBytes(body, "error.message").String())
			require.Empty(t, relay.sends(), "nothing is relayed")
		})
	}
}

// MAG-5247: a batch the router relayed and no provider answered gets one router error per request
// that has an id, under that id, in the batch's order; a batch refused as a whole gets one error under
// id null.
func TestJSONRPCRouterReplies_ABatchGetsOneErrorPerRequestUnlessRefusedWhole(t *testing.T) {
	batch := []byte(`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","method":"b"},{"jsonrpc":"2.0","id":"c","method":"c"}]`)
	reply := jsonRPCFailedRelayReply(nil, providerNamedError(routersession.PairingListEmptyError), "42", batch, false, nil)
	require.Equal(t, http.StatusServiceUnavailable, reply.status)
	members := gjson.ParseBytes(reply.body).Array()
	require.Len(t, members, 2, "the notification gets no reply: %s", reply.body)
	for i, id := range []string{`1`, `"c"`} {
		require.Equal(t, id, members[i].Get("id").Raw)
		require.Equal(t, int64(RouterReplyNoProviders.Code), members[i].Get("error.code").Int())
		require.Equal(t, "42", members[i].Get("error.data.guid").String())
	}

	refused := jsonRPCFailedRelayReply(nil, providerNamedError(common.APIDisabledError), "42", batch, false, nil)
	require.Equal(t, http.StatusBadRequest, refused.status)
	require.Equal(t, "null", gjson.GetBytes(refused.body, "id").Raw, "%s", refused.body)
	require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(refused.body, "error.code").Int())

	notifications := []byte(`[{"jsonrpc":"2.0","method":"a"}]`)
	none := jsonRPCFailedRelayReply(nil, providerNamedError(routersession.PairingListEmptyError), "42", notifications, false, nil)
	require.Equal(t, "null", gjson.GetBytes(none.body, "id").Raw, "a batch of notifications still gets the error once: %s", none.body)
}

// MAG-5247: relay_end records the status the client got (JSONRPCFailedRelayStatus), which is the
// status of the listener's reply for every row.
func TestJSONRPCFailedRelayStatus_IsTheReplysStatus(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result *common.RelayResult
		err    error
	}{
		{"parse error", nil, &gojson.SyntaxError{}},
		{"path not served", nil, common.APINotSupportedError},
		{"a Tendermint request that names no method", nil, ErrTendermintURINamesNoMethod},
		{"batch over the limit", nil, ErrBatchRequestSizeExceeded},
		{"no providers", nil, routersession.PairingListEmptyError},
		{"cross-validation cannot be staffed", &common.RelayResult{StatusCode: 500, CrossValidationFailureReason: common.CrossValidationReasonInsufficientCapacity}, errors.New("cv")},
		{"upstream answered", &common.RelayResult{StatusCode: 429, ClientFacing: &common.ClientFacingError{UpstreamStatus: 429, UpstreamBody: []byte(`{}`)}}, errors.New("throttled")},
		{"router fault", nil, errors.New("unexpected")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, jsonRPCFailedRelayReply(tc.result, tc.err, "1", []byte(`{"id":1}`), false, nil).status, JSONRPCFailedRelayStatus(tc.result, tc.err))
		})
	}
	require.Equal(t, http.StatusServiceUnavailable, JSONRPCFailedRelayStatus(&common.RelayResult{StatusCode: 500, CrossValidationFailureReason: common.CrossValidationReasonInsufficientCapacity}, errors.New("cv")),
		"the listener's 503, not the relay's 500")
}

// MAG-5247: the JSON-RPC and Tendermint RPC parsers refuse, before any provider is asked, a body that
// is JSON but no request, an empty batch, a request with no method (which used to be relayed as an
// unlisted method) and a batch none of whose elements names one; a body that is not JSON keeps the
// parser's own SyntaxError, which is JSON-RPC's parse error. A batch element that names no method
// beside one that does is relayed (rulebook Part I R-A;
// TestJSONRPCBatch_AnElementThatNamesNoMethodIsRelayed).
func TestParseJsonRPCRequests_RefusesWhatIsNoRequest(t *testing.T) {
	jsonRPCParser, err := NewJrpcChainParser()
	require.NoError(t, err)
	tendermintParser, err := NewTendermintRpcChainParser()
	require.NoError(t, err)
	for _, tc := range []struct {
		body string
		want error
	}{
		{`123`, ErrJsonRPCNotARequest},
		{`"eth_blockNumber"`, ErrJsonRPCNotARequest},
		{`[1,2]`, ErrJsonRPCNotARequest},
		{`[]`, ErrJsonRPCEmptyBatch},
		{`{}`, ErrJsonRPCRequestNamesNoMethod},
		{`null`, ErrJsonRPCRequestNamesNoMethod},
		{`{"jsonrpc":"2.0","id":7}`, ErrJsonRPCRequestNamesNoMethod},
		{`[null]`, ErrJsonRPCRequestNamesNoMethod},
		{`[{}]`, ErrJsonRPCRequestNamesNoMethod},
		{`[null,{"jsonrpc":"2.0","id":2}]`, ErrJsonRPCRequestNamesNoMethod},
		// A member that is neither an object nor null fails the batch, whatever is beside it: the
		// parser cannot read it as requests. So does an object member the parser cannot read, which may
		// name a method, and an array member, which may hold requests.
		{`[null,5]`, ErrJsonRPCNotARequest},
		{`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},5]`, ErrJsonRPCNotARequest},
		{`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},"x"]`, ErrJsonRPCNotARequest},
		{`[true,{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}]`, ErrJsonRPCNotARequest},
		{`[{"jsonrpc":2.0,"id":1,"method":"eth_chainId"},5]`, ErrJsonRPCNotARequest},
		{`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},{"method":7}]`, ErrJsonRPCNotARequest},
		{`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},[{"jsonrpc":"2.0","id":2,"method":"eth_chainId"}]]`, ErrJsonRPCNotARequest},
	} {
		t.Run(tc.body, func(t *testing.T) {
			_, _, err := parseJsonRPCRequests([]byte(tc.body))
			require.ErrorIs(t, err, tc.want)
			for _, parser := range []ChainParser{jsonRPCParser, tendermintParser} {
				_, err := parser.ParseMsg("", []byte(tc.body), http.MethodPost, nil, extensionslib.ExtensionInfo{})
				require.ErrorIs(t, err, tc.want, "%T", parser)
			}
		})
	}
	_, _, err = parseJsonRPCRequests([]byte(`{"jsonrpc":`))
	var syntaxErr *gojson.SyntaxError
	require.ErrorAs(t, err, &syntaxErr)
	require.NotErrorIs(t, err, ErrJsonRPCNotARequest)

	msgs, isBatch, err := parseJsonRPCRequests([]byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}]`))
	require.NoError(t, err)
	require.True(t, isBatch)
	require.Len(t, msgs, 1)
}

// A write refused for what the request says (a router-select-provider name the router does not
// have) is a 400 REQUEST_REFUSED, the one router reply to a write that is not a 200, and its
// error.data states the outcome as every router reply to a write does: write_outcome not_sent and the
// hash, the values of the result's Router-Write-Outcome and Router-Tx-Hash (Part IV section 4,
// "error.data"). A read's refusal carries neither. A request whose own router-providers-block excludes
// every provider is no refusal (Part I R-C): a write's router 200 not-sent write reply, which the write
// path built, is forwarded as it came, and a read gets PROVIDER_UNAVAILABLE. Round 1 refused the write
// with the read's 400 and no outcome.
func TestJSONRPCFailedRelayReply_ARefusedWriteStatesNotSent(t *testing.T) {
	notSentWrite := func(body string) *common.RelayResult {
		result := &common.RelayResult{StatusCode: http.StatusOK, Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{
			{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: "not_sent"},
			{Name: common.TX_HASH_HEADER_NAME, Value: "0xabc"},
		}}}
		if body != "" {
			result.ClientFacing = &common.ClientFacingError{UpstreamStatus: http.StatusOK, UpstreamBody: []byte(body), UpstreamContentType: "application/json"}
		}
		return result
	}
	const request = `{"jsonrpc":"2.0","id":7,"method":"eth_sendRawTransaction","params":["0x01"]}`
	const writeReply = `{"jsonrpc":"2.0","id":7,"error":{"code":-32092,"message":"No provider can serve this request - this transaction was not sent.","data":{"router_error":"NO_PROVIDERS","write_outcome":"not_sent","tx_hash":"0xabc","guid":"42"}}}`

	t.Run("a provider name the router does not have: 400 REQUEST_REFUSED stating not_sent", func(t *testing.T) {
		result := notSentWrite(`{"jsonrpc":"2.0","id":7,"error":{"code":-32091}}`)
		reply := jsonRPCFailedRelayReply(result, notConfiguredRelayError(), "42", []byte(request), false, nil)
		require.Equal(t, http.StatusBadRequest, reply.status)
		require.Equal(t, http.StatusBadRequest, JSONRPCFailedRelayStatus(result, notConfiguredRelayError()))
		require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(reply.body, "error.code").Int(), "%s", reply.body)
		require.JSONEq(t, `{"router_error":"REQUEST_REFUSED","write_outcome":"not_sent","tx_hash":"0xabc","guid":"42"}`, gjson.GetBytes(reply.body, "error.data").Raw)
		require.Equal(t, "7", gjson.GetBytes(reply.body, "id").Raw)
	})
	// A batch's Router-Write-Outcome has one value per request: the body reads the outcome the batch's
	// writes share, and names no hash (R-C: "data.write_outcome: not_sent when it holds a write").
	batchOf := func(header, batchOutcome string) *common.RelayResult {
		return &common.RelayResult{StatusCode: http.StatusOK, BatchWriteOutcome: batchOutcome, Reply: &pairingtypes.RelayReply{Metadata: []pairingtypes.Metadata{
			{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: header},
			{Name: common.TX_HASH_HEADER_NAME, Value: "-, 0xabc"},
		}}}
	}
	const batch = `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},` + request + `]`
	t.Run("a batch pinned to a name the router does not have: one object stating not_sent, no hash", func(t *testing.T) {
		reply := jsonRPCFailedRelayReply(batchOf("-, not_sent", "not_sent"), notConfiguredRelayError(), "42", []byte(batch), false, nil)
		require.Equal(t, http.StatusBadRequest, reply.status)
		require.Equal(t, "null", gjson.GetBytes(reply.body, "id").Raw, "%s", reply.body)
		require.JSONEq(t, `{"router_error":"REQUEST_REFUSED","write_outcome":"not_sent","guid":"42"}`, gjson.GetBytes(reply.body, "error.data").Raw)
	})
	t.Run("a batch whose writes are not all not_sent states none, as a single write's would", func(t *testing.T) {
		reply := jsonRPCFailedRelayReply(batchOf("-, unknown", "unknown"), notConfiguredRelayError(), "42", []byte(batch), false, nil)
		require.JSONEq(t, `{"router_error":"REQUEST_REFUSED","guid":"42"}`, gjson.GetBytes(reply.body, "error.data").Raw)
	})
	t.Run("a read's refusal states no outcome", func(t *testing.T) {
		reply := jsonRPCFailedRelayReply(&common.RelayResult{}, notConfiguredRelayError(), "42", []byte(`{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}`), false, nil)
		require.Equal(t, http.StatusBadRequest, reply.status)
		require.JSONEq(t, `{"router_error":"REQUEST_REFUSED","guid":"42"}`, gjson.GetBytes(reply.body, "error.data").Raw)
	})
	blocked := fmt.Errorf("relay failed: %w", fmt.Errorf("%w: %w", routersession.ProvidersBlockedByCallerError, routersession.PairingListEmptyError))
	t.Run("a block of every provider on a write: the 200 not-sent write reply, as it came", func(t *testing.T) {
		result := notSentWrite(writeReply)
		reply := jsonRPCFailedRelayReply(result, blocked, "42", []byte(request), false, nil)
		require.Equal(t, http.StatusOK, reply.status)
		require.Equal(t, http.StatusOK, JSONRPCFailedRelayStatus(result, blocked))
		require.JSONEq(t, writeReply, string(reply.body))
	})
	// Part I R-C, R-Q: a block of every provider the request could be sent to is a provider that
	// cannot be asked, PROVIDER_UNAVAILABLE at the pin's status, not a refused request (2b r3 on
	// #955: round 3 refused the read with 400 while it gave the write PROVIDER_UNAVAILABLE's 200).
	t.Run("a block of every provider on a read: PROVIDER_UNAVAILABLE", func(t *testing.T) {
		reply := jsonRPCFailedRelayReply(&common.RelayResult{}, blocked, "42", []byte(`{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}`), false, nil)
		require.Equal(t, http.StatusInternalServerError, reply.status)
		require.Equal(t, http.StatusInternalServerError, JSONRPCFailedRelayStatus(&common.RelayResult{}, blocked))
		require.Equal(t, int64(RouterReplyProviderUnavailable.Code), gjson.GetBytes(reply.body, "error.code").Int(), "%s", reply.body)
		require.Equal(t, RouterReplyProviderUnavailable.Name, gjson.GetBytes(reply.body, "error.data.router_error").String())
		require.Equal(t, ProvidersBlockedMessage, gjson.GetBytes(reply.body, "error.message").String())
		require.Equal(t, "7", gjson.GetBytes(reply.body, "id").Raw, "under the caller's id")
	})
}
