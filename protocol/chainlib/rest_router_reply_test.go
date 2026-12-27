package chainlib

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// restRouterReplyBody is Part I's envelope as a REST client reads it.
type restRouterReplyBody struct {
	Error struct {
		Code    string            `json:"code"`
		Message string            `json:"message"`
		Data    map[string]string `json:"data"`
	} `json:"error"`
}

// requireRESTRouterReply asserts body is the router's own REST reply with code: the name in
// error.code and error.data.router_error, a sentence, and error.data.guid equal to the Router-Guid
// header, guid. It returns the sentence.
func requireRESTRouterReply(t *testing.T, body []byte, guid string, code RouterReplyCode) string {
	t.Helper()
	var reply restRouterReplyBody
	require.NoError(t, json.Unmarshal(body, &reply), "body: %s", body)
	require.Equal(t, code.Name, reply.Error.Code, "body: %s", body)
	require.Equal(t, code.Name, reply.Error.Data["router_error"], "body: %s", body)
	require.NotEmpty(t, guid, "the reply carries Router-Guid")
	require.Equal(t, guid, reply.Error.Data["guid"], "error.data.guid is the Router-Guid header")
	require.NotEmpty(t, reply.Error.Message)
	return reply.Error.Message
}

// upstreamCalls records the requests that reached a provider, each by the method the node is sent:
// the type of the collection the request was parsed on, which the REST sender sends with.
type upstreamCalls struct {
	mu      sync.Mutex
	methods []string
}

func (u *upstreamCalls) record(method string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.methods = append(u.methods, method)
}

func (u *upstreamCalls) sent() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.methods...)
}

// cosmosHubParsingRelay is a relay that parses each request with parser (COSMOSHUB's REST spec),
// refuses what the parser refuses, and answers 200 for the rest; calls records the requests that
// reached it: the history rows a provider would write.
func cosmosHubParsingRelay(parser ChainParser) (relay *recordingRelaySender, calls *upstreamCalls) {
	calls = &upstreamCalls{}
	relay = &recordingRelaySender{send: func(call relayCall) (*common.RelayResult, error) {
		message, err := parser.ParseMsg(call.url, []byte(call.req), call.connectionType, call.metadata, extensionslib.ExtensionInfo{})
		if err != nil {
			return nil, err
		}
		calls.record(message.GetApiCollection().CollectionData.Type)
		return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(`{"ok":true}`)}, StatusCode: http.StatusOK}, nil
	}}
	return relay, calls
}

// cosmosHubRESTApp is the REST listener's app in front of cosmosHubParsingRelay, built as the router
// builds it (NewChainListener), with cmdFlags.
func cosmosHubRESTApp(t *testing.T, parser ChainParser, cmdFlags common.ConsumerCmdFlags) (app *fiber.App, calls *upstreamCalls) {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	relay, calls := cosmosHubParsingRelay(parser)
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	listener, err := NewChainListener(context.Background(), &routersession.RPCEndpoint{
		NetworkAddress: "127.0.0.1:0", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, HealthCheckPath: common.DEFAULT_HEALTH_PATH,
	}, relay, alwaysHealthyReporter{}, logger, parser, nil, nil)
	require.NoError(t, err)
	rest, isREST := listener.(*RestChainListener)
	require.True(t, isREST, "a REST endpoint's listener is the REST listener")
	return rest.newApp(context.Background(), cmdFlags), calls
}

// testApp sends req to app in memory and returns the status, headers and body.
func testApp(t *testing.T, app *fiber.App, req *http.Request) (int, http.Header, []byte) {
	t.Helper()
	resp, err := app.Test(req, int((10 * time.Second).Milliseconds()))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, resp.Header, body
}

// cosmosHubRESTParserWith is COSMOSHUB's REST parser from the bundled specs, after edit.
func cosmosHubRESTParserWith(t *testing.T, edit func(spec *spectypes.Spec)) ChainParser {
	t.Helper()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	edit(&spec)
	parser, err := NewChainParser(spectypes.APIInterfaceRest)
	require.NoError(t, err)
	parser.SetSpec(spec)
	return parser
}

// withoutRESTGETCollections drops COSMOSHUB's REST GET collections: a chain served over REST with POST
// only.
func withoutRESTGETCollections(spec *spectypes.Spec) {
	kept := spec.ApiCollections[:0]
	for _, collection := range spec.ApiCollections {
		if collection.CollectionData.ApiInterface == spectypes.APIInterfaceRest && collection.CollectionData.Type == http.MethodGet {
			continue
		}
		kept = append(kept, collection)
	}
	spec.ApiCollections = kept
}

// latestBlockPath is a path COSMOSHUB's REST GET collection lists.
const latestBlockPath = "/cosmos/base/tendermint/v1beta1/blocks/latest"

// MAG-5255 T1 and decision R-D4. A method the spec has no collection for is refused before any
// provider is asked: 405, Allow with the methods the path is served with, and REQUEST_REFUSED.
// COSMOSHUB serves REST with GET and POST, so Allow lists HEAD beside GET. A PUT, a PATCH and a DELETE
// of a path its GET collection lists used to get 501 (PUT, PATCH) or 204 with nothing done (DELETE).
// A GET in the same test reaches the provider.
func TestRESTListener_AMethodTheSpecHasNoCollectionForIs405(t *testing.T) {
	app, calls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), common.ConsumerCmdFlags{})

	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			status, header, body := testApp(t, app, httptest.NewRequest(method, latestBlockPath, strings.NewReader(`{"x":1}`)))
			require.Equal(t, http.StatusMethodNotAllowed, status, "body: %s", body)
			require.Equal(t, "GET, HEAD, POST", header.Get(fiber.HeaderAllow))
			require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, header.Get(fiber.HeaderContentType))
			message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
			require.Equal(t, "This path is not served with HTTP "+method+".", message)
		})
	}
	require.Empty(t, calls.sent(), "no provider is asked")

	status, _, body := testApp(t, app, httptest.NewRequest(http.MethodGet, latestBlockPath, nil))
	require.Equal(t, http.StatusOK, status, "body: %s", body)
	require.Equal(t, []string{http.MethodGet}, calls.sent(), "the GET reaches the provider")

	optionsStatus, _, _ := testApp(t, app, httptest.NewRequest(http.MethodOptions, latestBlockPath, nil))
	require.Equal(t, http.StatusNoContent, optionsStatus, "OPTIONS stays the CORS preflight")
}

// MAG-3525 (RFC 9110 section 9.1: a general-purpose server supports GET and HEAD). A HEAD of a path
// the spec serves with GET is relayed as that GET, once, and answered with the GET's status and
// headers and no body. It used to get 501 before any provider was asked.
func TestRESTListener_AHeadIsServedAsItsGet(t *testing.T) {
	app, calls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), common.ConsumerCmdFlags{})

	status, header, body := testApp(t, app, httptest.NewRequest(http.MethodHead, latestBlockPath, nil))
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, body, "a HEAD reply has no body")
	require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, header.Get(fiber.HeaderContentType), "the GET's headers")
	require.Equal(t, []string{http.MethodGet}, calls.sent(), "exactly one upstream call, and it is a GET")

	// Content-Length is the length of the body the GET sends (RFC 9110 section 8.6).
	_, getHeader, getBody := testApp(t, app, httptest.NewRequest(http.MethodGet, latestBlockPath, nil))
	require.Equal(t, strconv.Itoa(len(getBody)), header.Get(fiber.HeaderContentLength))
	require.Equal(t, getHeader.Get(fiber.HeaderContentLength), header.Get(fiber.HeaderContentLength))
}

// A HEAD on a chain whose REST spec has no GET collection is refused like any other method with no
// collection: 405, with Allow naming what the path is served with.
func TestRESTListener_AHeadWithNoGETCollectionIs405(t *testing.T) {
	app, calls := cosmosHubRESTApp(t, cosmosHubRESTParserWith(t, withoutRESTGETCollections), common.ConsumerCmdFlags{})

	status, header, body := testApp(t, app, httptest.NewRequest(http.MethodHead, "/cosmos/tx/v1beta1/txs", nil))
	require.Equal(t, http.StatusMethodNotAllowed, status)
	require.Empty(t, body, "a HEAD reply has no body")
	require.Equal(t, http.MethodPost, header.Get(fiber.HeaderAllow))
	require.NotEmpty(t, header.Get(common.GUID_HEADER_NAME))
	require.Empty(t, calls.sent(), "no provider is asked")
}

// A HEAD is parsed on the GET collection, so the node is sent that GET, and it is never a write: a path
// whose GET the spec marks as one serves no HEAD, and Allow leaves HEAD out there.
func TestRestParseMsg_AHeadIsParsedAsItsGetAndIsNeverAWrite(t *testing.T) {
	parser := cosmosHubRESTParser(t, true)
	message, err := parser.ParseMsg(latestBlockPath, nil, http.MethodHead, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, http.MethodGet, message.GetApiCollection().CollectionData.Type, "the node is sent the GET")
	require.Equal(t, latestBlockPath, message.GetApi().Name)

	writeGET := cosmosHubRESTParserWith(t, func(spec *spectypes.Spec) {
		for _, collection := range spec.ApiCollections {
			if collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest || collection.CollectionData.Type != http.MethodGet {
				continue
			}
			for _, api := range collection.Apis {
				if api.Name == latestBlockPath {
					api.Category.Stateful = common.CONSISTENCY_SELECT_ALL_PROVIDERS
				}
			}
		}
	})
	_, err = writeGET.ParseMsg(latestBlockPath, nil, http.MethodHead, nil, extensionslib.ExtensionInfo{})
	var notAllowed *RESTMethodNotAllowedError
	require.ErrorAs(t, err, &notAllowed)
	require.Equal(t, http.MethodHead, notAllowed.Method)
	require.Equal(t, []string{http.MethodGet, http.MethodPost}, notAllowed.Allow, "no HEAD where the GET is a write")
}

// The parser names the methods a path is served with when it refuses one: a GET-listed path is
// served by GET and HEAD, and, as an unlisted read, by POST.
func TestRestParseMsg_AMethodWithNoCollectionNamesTheServedMethods(t *testing.T) {
	parser := cosmosHubRESTParser(t, true)
	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete} {
		_, err := parser.ParseMsg(latestBlockPath, nil, method, nil, extensionslib.ExtensionInfo{})
		require.ErrorIs(t, err, common.APINotSupportedError, method)
		var notAllowed *RESTMethodNotAllowedError
		require.ErrorAs(t, err, &notAllowed, method)
		require.Equal(t, method, notAllowed.Method)
		require.Equal(t, []string{http.MethodGet, http.MethodHead, http.MethodPost}, notAllowed.Allow, method)
	}
}

// corsFlags is a listener configured with a list of origins, which it answers with the caller's own
// when listed, and to expose Router-Guid.
var corsFlags = common.ConsumerCmdFlags{OriginFlag: "https://app.example,https://other.example", ExposeHeadersFlag: common.GUID_HEADER_NAME}

// requireCORS asserts header is what the listener's CORS middleware sets for a listed origin.
func requireCORS(t *testing.T, header http.Header) {
	t.Helper()
	require.Equal(t, "https://app.example", header.Get("Access-Control-Allow-Origin"), "a browser can read the reply")
	require.Equal(t, common.GUID_HEADER_NAME, header.Get("Access-Control-Expose-Headers"))
	require.Contains(t, header.Get(fiber.HeaderVary), fiber.HeaderOrigin)
}

// sendRawHeaders writes head, a request's line and header block, to the REST listener at addr over a
// raw connection, and reads the reply. The web framework answers some requests from their headers
// alone, before it reads a body.
func sendRawHeaders(t *testing.T, addr, head string) (*http.Response, []byte) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = io.WriteString(conn, head)
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, body
}

// serveCosmosHubREST serves the REST listener in front of cosmosHubParsingRelay on a real port.
func serveCosmosHubREST(t *testing.T, cmdFlags common.ConsumerCmdFlags) (addr string, relay *recordingRelaySender, calls *upstreamCalls) {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	parser := cosmosHubRESTParser(t, true)
	relay, calls = cosmosHubParsingRelay(parser)
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	listener, err := NewChainListener(ctx, &routersession.RPCEndpoint{
		NetworkAddress: "127.0.0.1:0", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, HealthCheckPath: common.DEFAULT_HEALTH_PATH,
	}, relay, alwaysHealthyReporter{}, logger, parser, nil, nil)
	require.NoError(t, err)
	go listener.Serve(ctx, cmdFlags)
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, 10*time.Millisecond)
	return listener.GetListeningAddress(), relay, calls
}

// A body over the size limit is the router's refusal: 400 and REQUEST_REFUSED, where the web
// framework answered 413 with a plain-text body before any handler ran. Nothing is relayed. The
// framework refuses on the Content-Length alone, before it reads any of the body, so the request is
// sent as its headers. The reply carries the CORS headers the listener's middleware would have set,
// which never runs on this path.
func TestRESTListener_ABodyOverTheSizeLimitIs400(t *testing.T) {
	addr, relay, calls := serveCosmosHubREST(t, corsFlags)
	resp, body := sendRawHeaders(t, addr, fmt.Sprintf("POST /cosmos/tx/v1beta1/txs HTTP/1.1\r\nHost: %s\r\nOrigin: https://app.example\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", addr, fiber.DefaultBodyLimit+1))

	require.Equal(t, http.StatusBadRequest, resp.StatusCode, "body: %s", body)
	message := requireRESTRouterReply(t, body, resp.Header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, fmt.Sprintf("The request body is larger than the %d bytes the router accepts.", fiber.DefaultBodyLimit), message)
	require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, resp.Header.Get(fiber.HeaderContentType))
	requireCORS(t, resp.Header)
	require.Empty(t, calls.sent(), "nothing is relayed")
	require.Empty(t, relay.sends(), "no handler ran")

	app, atTheLimit := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), common.ConsumerCmdFlags{})
	status, _, atTheLimitBody := testApp(t, app, httptest.NewRequest(http.MethodPost, "/cosmos/tx/v1beta1/txs", strings.NewReader(strings.Repeat("a", fiber.DefaultBodyLimit))))
	require.Equal(t, http.StatusOK, status, "a body at the limit is relayed: %.200s", atTheLimitBody)
	require.Len(t, atTheLimit.sent(), 1)
}

// A header block over the listener's read buffer (128 KiB) is refused like a body over the limit: 400
// and REQUEST_REFUSED, where the web framework answered 431 with plain text. The framework gives up
// before it has read the headers, so the reply cannot echo the caller's Origin: under the router's
// default --cors-origin "*" it carries Access-Control-Allow-Origin: *, and under a list of origins
// none.
func TestRESTListener_HeadersOverTheReadBufferAre400(t *testing.T) {
	addr, relay, _ := serveCosmosHubREST(t, common.ConsumerCmdFlags{OriginFlag: "*"})
	resp, body := sendRawHeaders(t, addr, fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nOrigin: https://app.example\r\nX-Large: %s\r\n\r\n", latestBlockPath, addr, strings.Repeat("a", 129*1024)))

	require.Equal(t, http.StatusBadRequest, resp.StatusCode, "body: %s", body)
	message := requireRESTRouterReply(t, body, resp.Header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, "The request headers are larger than the router accepts.", message)
	require.Equal(t, "*", resp.Header.Get("Access-Control-Allow-Origin"), "a browser can read the reply")
	require.Empty(t, relay.sends(), "no handler ran")
}

// A method the web framework does not know (PROPFIND) used to get a plain-text 400, "Invalid http
// method", with no Allow and no Router-Guid. It is refused like a method the spec has no collection
// for: 405, Allow, REQUEST_REFUSED, with the CORS headers. Without the chain's parser the listener
// cannot name the path's methods, and answers 400.
func TestRESTListener_AMethodTheFrameworkDoesNotKnowIs405(t *testing.T) {
	app, calls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), corsFlags)
	req := httptest.NewRequest("PROPFIND", latestBlockPath, nil)
	req.Header.Set(fiber.HeaderOrigin, "https://app.example")
	status, header, body := testApp(t, app, req)
	require.Equal(t, http.StatusMethodNotAllowed, status, "body: %s", body)
	require.Equal(t, "GET, HEAD, POST", header.Get(fiber.HeaderAllow))
	message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, "This path is not served with HTTP PROPFIND.", message)
	requireCORS(t, header)
	require.Empty(t, calls.sent())

	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	withoutParser := NewRestChainListener(context.Background(), &routersession.RPCEndpoint{
		NetworkAddress: "127.0.0.1:0", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, HealthCheckPath: common.DEFAULT_HEALTH_PATH,
	}, &recordingRelaySender{}, alwaysHealthyReporter{}, logger).newApp(context.Background(), common.ConsumerCmdFlags{})
	status, header, body = testApp(t, withoutParser, httptest.NewRequest("PROPFIND", latestBlockPath, nil))
	require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
	require.Equal(t, "The router does not serve HTTP PROPFIND.", requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused))
}

// A REST listener whose spec serves nothing, because the chain's spec is switched off or every REST
// collection in it is, refuses every method alike, as it refuses an api the spec switches off: 400,
// REQUEST_REFUSED, "This API is disabled on this router.", and no provider is asked. It used to answer
// a method with no collection, and on a disabled spec every method, with a 405 whose Allow was empty
// and which counted the router's configuration as the caller's mistake. A method the framework does
// not know (PROPFIND) gets the same 400. The caller-error count is untouched; a 405 on a spec that
// serves something still counts, which shows the counter is wired.
func TestRESTListener_ASpecThatServesNothingRefusesEveryMethodWith400(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(spec *spectypes.Spec)
	}{
		{"the chain's spec switched off", func(spec *spectypes.Spec) { spec.Enabled = false }},
		{"every REST collection switched off", func(spec *spectypes.Spec) {
			switched := 0
			for _, collection := range spec.ApiCollections {
				if collection.CollectionData.ApiInterface == spectypes.APIInterfaceRest {
					collection.Enabled = false
					switched++
				}
			}
			require.Positive(t, switched)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callerErrors := &metricCounter{}
			common.SetErrorMetricsCallback(callerErrors.callback())
			t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
			app, calls := cosmosHubRESTApp(t, cosmosHubRESTParserWith(t, tc.edit), common.ConsumerCmdFlags{})

			for _, req := range []struct{ method, path string }{
				{http.MethodGet, latestBlockPath},
				{http.MethodGet, "/a/path/no/collection/lists"},
				{http.MethodHead, latestBlockPath},
				{http.MethodPost, "/cosmos/tx/v1beta1/txs"},
				{http.MethodPut, latestBlockPath},
				{http.MethodDelete, latestBlockPath},
				{"PROPFIND", latestBlockPath},
			} {
				status, header, body := testApp(t, app, httptest.NewRequest(req.method, req.path, strings.NewReader(`{"x":1}`)))
				require.Equal(t, http.StatusBadRequest, status, "%s %s body: %s", req.method, req.path, body)
				require.Empty(t, header.Values(fiber.HeaderAllow), "%s %s: no 405, so no Allow", req.method, req.path)
				if req.method != http.MethodHead {
					message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
					require.Equal(t, "This API is disabled on this router.", message, "%s %s", req.method, req.path)
				}
			}
			require.Empty(t, calls.sent(), "no provider is asked")
			callerErrors.mu.Lock()
			counted := callerErrors.count
			callerErrors.mu.Unlock()
			require.Zero(t, counted, "the router's configuration is not counted as a caller's mistake")
		})
	}

	callerErrors := &metricCounter{}
	common.SetErrorMetricsCallback(callerErrors.callback())
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	app, _ := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), common.ConsumerCmdFlags{})
	status, _, _ := testApp(t, app, httptest.NewRequest(http.MethodPut, latestBlockPath, nil))
	require.Equal(t, http.StatusMethodNotAllowed, status)
	callerErrors.mu.Lock()
	defer callerErrors.mu.Unlock()
	require.Equal(t, 1, callerErrors.count, "a 405 on a spec that serves something is a caller's mistake")
	require.Equal(t, common.RouterErrorUserInvalidRequest.Name, callerErrors.last.name)
}

// Every error the web framework or a route gives the error handler is the router's own reply, with
// the envelope, Router-Guid and the CORS headers: a 4xx is REQUEST_REFUSED at its status (the size
// limits at 400), anything else ROUTER_FAULT.
func TestRESTFrameworkErrorHandler_EveryErrorIsTheRoutersReply(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		status  int
		code    RouterReplyCode
		message string
	}{
		{"body over the limit", fiber.ErrRequestEntityTooLarge, http.StatusBadRequest, RouterReplyRequestRefused, fmt.Sprintf("The request body is larger than the %d bytes the router accepts.", fiber.DefaultBodyLimit)},
		{"headers over the read buffer", fiber.ErrRequestHeaderFieldsTooLarge, http.StatusBadRequest, RouterReplyRequestRefused, "The request headers are larger than the router accepts."},
		{"a body in a coding the router does not decode", errRequestBodyCodingUnsupported, http.StatusUnsupportedMediaType, RouterReplyRequestRefused, errRequestBodyCodingUnsupported.Message},
		{"a body that does not decode", errRequestBodyNotDecoded, http.StatusBadRequest, RouterReplyRequestRefused, errRequestBodyNotDecoded.Message},
		{"a request the framework cannot read", fiber.NewError(http.StatusBadRequest, "cannot parse request line"), http.StatusBadRequest, RouterReplyRequestRefused, "The router could not read this request."},
		{"a read that timed out", fiber.ErrRequestTimeout, http.StatusRequestTimeout, RouterReplyRequestRefused, "The router could not read this request."},
		// ROUTER_FAULT is always 500 (ticket 5255): the framework's 502, for a network error reading
		// the request, would read as NO_PROVIDER_ANSWER's.
		{"a framework 5xx", fiber.ErrBadGateway, http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
		{"a framework 503", fiber.ErrServiceUnavailable, http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
		{"a route's own error", errors.New("write failed"), http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New(fiber.Config{ErrorHandler: restFrameworkErrorHandler(corsFlags, "COSMOSHUB")})
			app.Get("/*", func(*fiber.Ctx) error { return tc.err })
			req := httptest.NewRequest(http.MethodGet, "/x", nil)
			req.Header.Set(fiber.HeaderOrigin, "https://app.example")
			status, header, body := testApp(t, app, req)
			require.Equal(t, tc.status, status, "body: %s", body)
			require.Equal(t, tc.message, requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), tc.code))
			requireCORS(t, header)
			require.NotContains(t, string(body), "write failed", "no internal text")
		})
	}
}

// A request for an api the spec switches off is refused with 400 and REQUEST_REFUSED, where it got
// a masked 500. Its path's Allow leaves the switched-off GET out, and HEAD with it.
func TestRESTListener_AnApiTheSpecSwitchesOffIs400(t *testing.T) {
	parser := cosmosHubRESTParserWith(t, func(spec *spectypes.Spec) {
		switched := 0
		for _, collection := range spec.ApiCollections {
			if collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest || collection.CollectionData.Type != http.MethodGet {
				continue
			}
			for _, api := range collection.Apis {
				if api.Name == latestBlockPath {
					api.Enabled = false
					switched++
				}
			}
		}
		require.Equal(t, 1, switched)
	})
	app, calls := cosmosHubRESTApp(t, parser, common.ConsumerCmdFlags{})

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		status, header, body := testApp(t, app, httptest.NewRequest(method, latestBlockPath, nil))
		require.Equal(t, http.StatusBadRequest, status, "%s body: %s", method, body)
		if method == http.MethodGet {
			message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
			require.Equal(t, "This API is disabled on this router.", message)
		}
	}

	status, header, _ := testApp(t, app, httptest.NewRequest(http.MethodPut, latestBlockPath, nil))
	require.Equal(t, http.StatusMethodNotAllowed, status)
	require.Equal(t, http.MethodPost, header.Get(fiber.HeaderAllow), "a switched-off GET does not serve the path")
	require.Empty(t, calls.sent())
}

// A path the parser cannot read (an invalid percent-escape) is refused with 400 and REQUEST_REFUSED,
// where it got a masked 500.
func TestRESTListener_APathThatCannotBeReadIs400(t *testing.T) {
	app, calls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), common.ConsumerCmdFlags{})
	req := httptest.NewRequest(http.MethodGet, latestBlockPath, nil)
	req.URL.RawPath, req.URL.Path = "/cosmos/%zz", "/cosmos/%zz"
	req.RequestURI = "/cosmos/%zz"
	status, header, body := testApp(t, app, req)
	require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
	message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, "The request path cannot be read.", message)
	require.Empty(t, calls.sent())
}

// restRouterReplyCase is one row of the REST listener's own replies, from the relay's error.
type restRouterReplyCase struct {
	name    string
	result  *common.RelayResult
	err     error
	status  int
	code    RouterReplyCode
	message string
}

// writeOutcomeUnknown is an error a write ends with when it may have run, as the router's unclear
// write is.
type writeOutcomeUnknown struct{}

const writeOutcomeUnknownSentence = "transaction status unclear: a node's answer was lost; the transaction may already have been submitted"

func (writeOutcomeUnknown) Error() string                      { return writeOutcomeUnknownSentence }
func (writeOutcomeUnknown) WriteOutcomeUnknownMessage() string { return writeOutcomeUnknownSentence }

// restRouterReplyCases is one row for every error the REST listener can receive and the reply it
// gives, in the order restRefusal and restRouterReplyFor read them.
func restRouterReplyCases() []restRouterReplyCase {
	// A transport error that names an address, the relay's error in the rows below: no reply may carry
	// it.
	const cause = `Post "https://node.example.com/v2/SECRETKEY": dial tcp 10.0.0.1:443: connect: connection refused`
	noAnswer := func(status int, cf common.ClientFacingError) *common.RelayResult {
		return &common.RelayResult{StatusCode: status, ClientFacing: &cf}
	}
	crossValidation := func(reason string) *common.RelayResult {
		return &common.RelayResult{StatusCode: http.StatusInternalServerError, CrossValidationFailureReason: reason}
	}
	// A failed relay that asked a provider names it in Router-Provider-Address.
	asked := &common.RelayResult{StatusCode: http.StatusInternalServerError, Reply: &pairingtypes.RelayReply{
		Metadata: []pairingtypes.Metadata{{Name: common.PROVIDER_ADDRESS_HEADER_NAME, Value: "upstream-1"}},
	}}
	_, _, headerErr := (&BaseProtocolMessage{directiveHeaders: map[string]string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "2"}}).GetCrossValidationParameters()
	_, _, emptyGroupsErr := CrossValidationGroups(&BaseProtocolMessage{directiveHeaders: map[string]string{
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "2",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
		common.CROSS_VALIDATION_HEADER_GROUPS:              " , ",
	}})
	_, _, badFieldErr := CrossValidationCompareField(&BaseProtocolMessage{directiveHeaders: map[string]string{common.CROSS_VALIDATION_HEADER_COMPARE_FIELD: "block_id..hash"}})
	const compareFieldRefused = "The router-cross-validation-compare-field header cannot be used: name one field of the reply by its path, such as result.hash on JSON-RPC or block_id.hash on REST, and send it with router-cross-validation-max-participants and router-cross-validation-agreement-threshold. A batch and a gRPC request cannot use it."
	const groupsRefused = "The router-cross-validation-groups header cannot be used: name at least one provider group, and send it with router-cross-validation-max-participants and router-cross-validation-agreement-threshold."
	const (
		noProviders    = "No provider can serve this request."
		noAnswerWithin = "No provider answered this request within its timeout."
		pinUnavailable = "The selected provider cannot be asked."
		disagreed      = "The providers did not agree on an answer."
	)
	return []restRouterReplyCase{
		// REQUEST_REFUSED: the request itself.
		{"a method the spec serves, on a path no collection reaches", nil, fmt.Errorf("%w: no GET collection serves the path /notInTheSpec", common.APINotSupportedError), http.StatusBadRequest, RouterReplyRequestRefused, "This path is not served."},
		{"a named provider not configured", nil, routersession.SelectedProviderNotConfiguredError, http.StatusBadRequest, RouterReplyRequestRefused, routersession.SelectedProviderNotConfiguredError.Error() + "."},
		{"an api switched off", nil, common.APIDisabledError, http.StatusBadRequest, RouterReplyRequestRefused, "This API is disabled on this router."},
		{"a spec with no enabled REST collection", nil, ErrRESTSpecServesNothing, http.StatusBadRequest, RouterReplyRequestRefused, "This API is disabled on this router."},
		{"a path that cannot be read", nil, fmt.Errorf("%w: %w", ErrRESTRequestPathUnreadable, errors.New(`parse "/%zz": invalid URL escape "%zz"`)), http.StatusBadRequest, RouterReplyRequestRefused, "The request path cannot be read."},
		{"a groups header that names no group, beside valid numbers", nil, fmt.Errorf("invalid cross-validation headers: %w", emptyGroupsErr), http.StatusBadRequest, RouterReplyRequestRefused, groupsRefused},
		{"a groups header on a request that is not cross-validated", nil, fmt.Errorf("invalid cross-validation headers: %w", CrossValidationGroupsWithoutCrossValidationError()), http.StatusBadRequest, RouterReplyRequestRefused, groupsRefused},
		{"a compare-field header that is not a path", nil, fmt.Errorf("invalid cross-validation headers: %w", badFieldErr), http.StatusBadRequest, RouterReplyRequestRefused, compareFieldRefused},
		{"a compare-field header on a request that is not cross-validated", nil, fmt.Errorf("invalid cross-validation headers: %w", CrossValidationCompareFieldWithoutCrossValidationError()), http.StatusBadRequest, RouterReplyRequestRefused, compareFieldRefused},
		{"one cross-validation header without the other", nil, fmt.Errorf("invalid cross-validation headers: %w", headerErr), http.StatusBadRequest, RouterReplyRequestRefused, "The cross-validation headers cannot be used: send router-cross-validation-max-participants and router-cross-validation-agreement-threshold together, as positive integers, the threshold no greater than the participants."},
		{"a router-providers-block that excludes every provider", &common.RelayResult{}, fmt.Errorf("%w: %w", routersession.ProvidersBlockedByCallerError, routersession.PairingListEmptyError), http.StatusBadRequest, RouterReplyRequestRefused, "The request's router-providers-block excludes every provider that could serve this request."},
		// OUTCOME_UNKNOWN: read first.
		{"a write whose outcome is unknown", &common.RelayResult{StatusCode: http.StatusInternalServerError}, writeOutcomeUnknown{}, http.StatusInternalServerError, RouterReplyOutcomeUnknown, writeOutcomeUnknownSentence},
		{"a write whose outcome is unknown, wrapped beside a pairing that ran out", &common.RelayResult{}, fmt.Errorf("relay: %w: %w", writeOutcomeUnknown{}, routersession.PairingListEmptyError), http.StatusInternalServerError, RouterReplyOutcomeUnknown, writeOutcomeUnknownSentence},
		{"a write whose outcome is unknown, beside a no-answer", noAnswer(http.StatusGatewayTimeout, common.ClientFacingError{TimedOut: true}), writeOutcomeUnknown{}, http.StatusInternalServerError, RouterReplyOutcomeUnknown, writeOutcomeUnknownSentence},
		// NO_PROVIDER_ANSWER: the relay's no-answer verdict.
		{"no provider answered: refused", noAnswer(http.StatusBadGateway, common.ClientFacingError{RouterErrorCode: 1002, RouterErrorName: "PROTOCOL_CONNECTION_REFUSED"}), errors.New(cause), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"no provider answered: timed out", noAnswer(http.StatusGatewayTimeout, common.ClientFacingError{TimedOut: true, Timeout: 10 * time.Second, RouterErrorCode: 1007, RouterErrorName: "PROTOCOL_CONTEXT_DEADLINE"}), errors.New(cause), http.StatusGatewayTimeout, RouterReplyNoProviderAnswer, "No provider answered this request within 10s."},
		{"no provider answered: timed out, no timeout known", noAnswer(http.StatusGatewayTimeout, common.ClientFacingError{TimedOut: true}), errors.New(cause), http.StatusGatewayTimeout, RouterReplyNoProviderAnswer, noAnswerWithin},
		// Cross-validation.
		{"cross-validation: too few providers", crossValidation(common.CrossValidationReasonInsufficientCapacity), fmt.Errorf("capacity: %w", routersession.PairingListEmptyError), http.StatusServiceUnavailable, RouterReplyNoProviders, "Not enough providers can serve this request to cross-validate it."},
		{"cross-validation: too few groups", crossValidation(common.CrossValidationReasonInsufficientGroups), fmt.Errorf("groups: %w", routersession.PairingListEmptyError), http.StatusServiceUnavailable, RouterReplyNoProviders, "Not enough providers can serve this request to cross-validate it."},
		{"cross-validation: the providers disagreed", crossValidation(common.CrossValidationReasonNoAgreement), errors.New("cross-validation failed: agreement threshold not reached"), http.StatusInternalServerError, RouterReplyNoProviderAnswer, disagreed},
		{"cross-validation: no reply carries the compared field", crossValidation(common.CrossValidationReasonCompareFieldMissing), errors.New("cross-validation failed: no reply carries the compared field"), http.StatusInternalServerError, RouterReplyNoProviderAnswer, "No provider's reply carries the field named in router-cross-validation-compare-field."},
		{"cross-validation: agreement without group diversity", crossValidation(common.CrossValidationReasonDiversityUnmet), errors.New("diversity unmet"), http.StatusInternalServerError, RouterReplyNoProviderAnswer, disagreed},
		{"cross-validation: groups did not reach their quorum", crossValidation(common.CrossValidationReasonGroupQuorumUnmet), errors.New("group quorum unmet"), http.StatusInternalServerError, RouterReplyNoProviderAnswer, disagreed},
		{"cross-validation: too few answers", crossValidation(common.CrossValidationReasonInsufficientResponses), errors.New("insufficient responses"), http.StatusInternalServerError, RouterReplyNoProviderAnswer, "Too few providers answered to cross-validate this request."},
		// PROVIDER_UNAVAILABLE: the pin.
		{"the pinned provider cannot be asked", &common.RelayResult{}, fmt.Errorf("selection: %w", routersession.SelectedProviderUnavailableError), http.StatusInternalServerError, RouterReplyProviderUnavailable, pinUnavailable},
		{"the pinned provider has already failed (pinned and blocked)", &common.RelayResult{}, fmt.Errorf("selection: %w", routersession.SelectedProviderAlreadyFailedError), http.StatusInternalServerError, RouterReplyProviderUnavailable, pinUnavailable},
		// NO_PROVIDERS: nothing to ask.
		{"no provider left in the pool", &common.RelayResult{}, fmt.Errorf("relay: %w", routersession.PairingListEmptyError), http.StatusServiceUnavailable, RouterReplyNoProviders, noProviders},
		{"every endpoint disabled", &common.RelayResult{}, fmt.Errorf("relay: %w", routersession.AllProviderEndpointsDisabledError), http.StatusServiceUnavailable, RouterReplyNoProviders, noProviders},
		{"every provider too far behind the chain tip", &common.RelayResult{}, fmt.Errorf("every endpoint lags: %w", routersession.ConsistencyPreValidationError), http.StatusServiceUnavailable, RouterReplyNoProviders, noProviders},
		// The same causes once a provider was asked: the request ran out of providers after an
		// attempt, so no provider answered it, as gRPC reads it (grpcRelayFailedReply). The pin
		// does not depend on it.
		{"no provider left in the pool, after a provider was asked", asked, fmt.Errorf("relay: %w", routersession.PairingListEmptyError), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"every endpoint disabled, after a provider was asked", asked, fmt.Errorf("relay: %w", routersession.AllProviderEndpointsDisabledError), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"every provider too far behind the chain tip, after a provider was asked", asked, fmt.Errorf("every endpoint lags: %w", routersession.ConsistencyPreValidationError), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"no provider left in the pool, after a provider's 429 was handed on", &common.RelayResult{StatusCode: http.StatusTooManyRequests}, fmt.Errorf("relay: %w", routersession.PairingListEmptyError), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"the pinned provider cannot be asked, after a provider was asked", asked, fmt.Errorf("selection: %w", routersession.SelectedProviderUnavailableError), http.StatusInternalServerError, RouterReplyProviderUnavailable, pinUnavailable},
		// NO_PROVIDER_ANSWER: the budget, or an attempt with no answer to forward.
		{"the budget ran out before an attempt came back", &common.RelayResult{}, fmt.Errorf("relay: %w", context.DeadlineExceeded), http.StatusGatewayTimeout, RouterReplyNoProviderAnswer, noAnswerWithin},
		{"a provider was asked and no answer can be forwarded", asked, errors.New("failed relay, insufficient results: " + cause), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"a provider attempt's connection broke, unclassified (ticket 5200)", nil, brokenPipeOnAPost(), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"a provider attempt's network read timed out, unclassified", nil, fmt.Errorf("http request failed: %w", &url.Error{Op: "Get", URL: "https://node.example.com/v2/SECRETKEY", Err: &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}}), http.StatusGatewayTimeout, RouterReplyNoProviderAnswer, noAnswerWithin},
		// A failed relay whose result carries a provider's status, here a 503 its reply was handed on
		// with, asked a provider even where the reply names none: no answer to forward, never
		// ROUTER_FAULT, and never a 503, which is NO_PROVIDERS.
		{"a failed relay carrying a provider's status", &common.RelayResult{StatusCode: http.StatusServiceUnavailable}, errors.New("all providers failed"), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		{"a failed relay carrying a provider's 429", &common.RelayResult{StatusCode: http.StatusTooManyRequests}, errors.New("all providers failed"), http.StatusBadGateway, RouterReplyNoProviderAnswer, restNoAnswerMessage},
		// ROUTER_FAULT: only what the router did not expect, always 500.
		{"an error the router did not expect", nil, errors.New("RestChainParser not defined"), http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
		{"an error the router did not expect, at the router's own 500", &common.RelayResult{StatusCode: http.StatusInternalServerError}, errors.New("unexpected"), http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
		{"the fleet's sticky claim could not be established (--shared-state)", &common.RelayResult{}, fmt.Errorf("sticky session: could not claim an upstream for the fleet: %w", routersession.ErrStickyUnavailable), http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
	}
}

// MAG-5255: every reply the REST listener writes itself is Part I's envelope with the right status,
// the guid in error.data.guid and Router-Guid, and one sentence that names no provider, address or
// transport error. Masked mode changes none of it: it never hides router_error or the guid, and
// the sentences hold nothing to mask.
func TestRESTFailedRelayReply_TheRoutersOwnReplies(t *testing.T) {
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	const guid = "5907"
	for _, masked := range []bool{false, true} {
		for _, tc := range restRouterReplyCases() {
			t.Run(fmt.Sprintf("masked=%v/%s", masked, tc.name), func(t *testing.T) {
				if masked {
					setMasked(t)
				}
				reply := failedRelayReplyFor(tc.result, tc.err, guid, nil, restFailedRelay, logger)
				require.Equal(t, tc.status, reply.status)
				require.Equal(t, reply.status, RESTFailedRelayStatus(tc.result, tc.err), "relay_end records the status the client gets")
				require.False(t, reply.fromUpstream)
				require.False(t, reply.listenerAnswer, "the failure line is written")
				require.Equal(t, guid, reply.guid, "Router-Guid")
				require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, reply.contentType)
				message := requireRESTRouterReply(t, reply.body, reply.guid, tc.code)
				require.Equal(t, tc.message, message)
				for _, leaked := range []string{"node.example.com", "SECRETKEY", "10.0.0.1", "10.42.1.188", "203.0.113.7", "dial tcp", "write tcp", "connection refused", "broken pipe"} {
					require.NotContains(t, string(reply.body), leaked)
				}
			})
		}
	}
}

// ROUTER_FAULT is the reply to what the router did not expect, never to an error it knows: each error
// and sentinel listed here, bare or wrapped, gets a reply of its own. The list is chosen by hand, the
// errors the router's own replies name, so an error added later falls to ROUTER_FAULT until it is
// given a row. One known error lands there on purpose and is not listed:
// routersession.ErrStickyUnavailable, the fleet's sticky claim store unreachable under --shared-state,
// is the router's own dependency failing (restRouterReplyCases pins it).
func TestRESTRouterReplyFor_NoKnownErrorIsARouterFault(t *testing.T) {
	known := []error{
		common.APINotSupportedError,
		routersession.SelectedProviderNotConfiguredError,
		routersession.SelectedProviderUnavailableError,
		routersession.SelectedProviderAlreadyFailedError,
		routersession.PairingListEmptyError,
		routersession.ProvidersBlockedByCallerError,
		routersession.AllProviderEndpointsDisabledError,
		routersession.ConsistencyPreValidationError,
		context.DeadlineExceeded,
		common.APIDisabledError,
		ErrRESTRequestPathUnreadable,
		ErrRESTSpecServesNothing,
		ErrInvalidCrossValidationHeaders,
		writeOutcomeUnknown{},
		brokenPipeOnAPost(),
	}
	for _, err := range known {
		for _, form := range []error{err, fmt.Errorf("relay failed: %w", err)} {
			if refusal, ok := restRefusal(form); ok {
				require.Equal(t, RouterReplyRequestRefused, refusal.code, form.Error())
				continue
			}
			require.NotEqual(t, RouterReplyRouterFault, restRouterReplyFor(&common.RelayResult{}, form).code, form.Error())
		}
	}
	for _, reason := range []string{
		common.CrossValidationReasonInsufficientCapacity, common.CrossValidationReasonInsufficientGroups,
		common.CrossValidationReasonNoAgreement, common.CrossValidationReasonDiversityUnmet,
		common.CrossValidationReasonGroupQuorumUnmet, common.CrossValidationReasonInsufficientResponses,
		common.CrossValidationReasonCompareFieldMissing,
	} {
		reply := restRouterReplyFor(&common.RelayResult{CrossValidationFailureReason: reason}, errors.New("cross-validation failed"))
		require.NotEqual(t, RouterReplyRouterFault, reply.code, reason)
	}
}

// A node's answer is still forwarded as it came, in masked mode too: no envelope, no guid in it.
func TestRESTFailedRelayReply_ANodesAnswerIsForwardedAsItCame(t *testing.T) {
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	nodeBody := []byte(`<html>503 Service Unavailable</html>`)
	for _, masked := range []bool{false, true} {
		t.Run(fmt.Sprintf("masked=%v", masked), func(t *testing.T) {
			if masked {
				setMasked(t)
			}
			result := &common.RelayResult{StatusCode: http.StatusServiceUnavailable, ClientFacing: &common.ClientFacingError{
				UpstreamStatus: http.StatusServiceUnavailable, UpstreamBody: nodeBody, UpstreamContentType: "text/html",
			}}
			reply := failedRelayReplyFor(result, errors.New("upstream failed"), "5907", nil, restFailedRelay, logger)
			require.True(t, reply.fromUpstream)
			require.Equal(t, http.StatusServiceUnavailable, reply.status)
			require.Equal(t, reply.status, RESTFailedRelayStatus(result, errors.New("upstream failed")), "relay_end records the status the client gets")
			require.Equal(t, nodeBody, reply.body)
			require.Equal(t, "text/html", reply.contentType)
			require.Empty(t, reply.guid)
		})
	}
}

// relay_end records a failed REST request's status as RESTFailedRelayStatus gives it. For a request
// the parser refuses, that is the status the listener puts on the wire: the 405 of a method the path
// is not served with, the 400 of a path no method is served on, and the 400 of a spec that serves
// nothing. (The relay's own failures are TestRESTFailedRelayReply_TheRoutersOwnReplies's rows, each
// checked against the reply the listener writes.)
func TestRESTFailedRelayStatus_IsWhatTheListenerSendsForAParserRefusal(t *testing.T) {
	for _, tc := range []struct {
		name         string
		parser       ChainParser
		method, path string
		status       int
	}{
		{"a method the path is not served with", cosmosHubRESTParser(t, true), http.MethodPut, latestBlockPath, http.StatusMethodNotAllowed},
		{"a listed path, in a method the spec lacks", tonRESTParser(t), http.MethodPut, "/getMasterchainInfo", http.StatusMethodNotAllowed},
		{"a path no method is served on, in a method the spec serves", tonRESTParser(t), http.MethodGet, "/notInTheSpec", http.StatusBadRequest},
		{"a path no method is served on, in a method the spec lacks", tonRESTParser(t), http.MethodDelete, "/notInTheSpec", http.StatusBadRequest},
		{"a spec that serves nothing", cosmosHubRESTParserWith(t, func(spec *spectypes.Spec) { spec.Enabled = false }), http.MethodGet, latestBlockPath, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.parser.ParseMsg(tc.path, nil, tc.method, nil, extensionslib.ExtensionInfo{})
			require.Error(t, err)
			app, _ := cosmosHubRESTApp(t, tc.parser, common.ConsumerCmdFlags{})
			status, _, body := testApp(t, app, httptest.NewRequest(tc.method, tc.path, nil))
			require.Equal(t, tc.status, status, "body: %s", body)
			require.Equal(t, status, RESTFailedRelayStatus(nil, err), "relay_end records the status the client gets")
		})
	}
}

// Over HTTP, the listener puts each of these replies on the wire with Router-Guid equal to
// error.data.guid, including a reply to a request the parser refused, which carries no relay
// headers.
func TestRESTListener_EveryRouterReplyCarriesRouterGuid(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	for _, tc := range restRouterReplyCases() {
		t.Run(tc.name, func(t *testing.T) {
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			listener := NewRestChainListener(context.Background(), &routersession.RPCEndpoint{
				NetworkAddress: "127.0.0.1:0", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, HealthCheckPath: common.DEFAULT_HEALTH_PATH,
			}, &recordingRelaySender{send: answeringWith(tc.result, tc.err)}, alwaysHealthyReporter{}, logger)
			app := listener.newApp(context.Background(), common.ConsumerCmdFlags{})
			status, header, body := testApp(t, app, httptest.NewRequest(http.MethodGet, latestBlockPath, nil))
			require.Equal(t, tc.status, status, "body: %s", body)
			require.Equal(t, tc.message, requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), tc.code))
		})
	}
}

// tonRESTParser is the REST parser of a chain whose collections all sit on an internal path: TONT
// (testdata/ton_internal_paths.json), which imports TON's GET and POST collections on /v2 and /v3.
func tonRESTParser(t *testing.T) ChainParser {
	t.Helper()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"testdata"}, "TONT")
	require.NoError(t, err)
	parser, err := NewChainParser(spectypes.APIInterfaceRest)
	require.NoError(t, err)
	parser.SetSpec(spec)
	return parser
}

// On a spec whose collections all sit on an internal path, a path none of them lists reaches no
// collection: an unlisted path is relayed only on a collection with no internal path (ticket 4181 is
// to let it reach the node). No method is served on such a path, so every method there is refused
// with the path's 400, "This path is not served.": a method the spec serves elsewhere, one it has no
// collection for and one the web framework does not know alike. A 405 would name in Allow methods
// refused there too (RFC 9110 §15.5.6); it named every method the spec serves somewhere, and main
// answered 501. Each refusal is counted once as the caller's, USER_INVALID_REQUEST (main counted it
// as NODE_ENDPOINT_NOT_FOUND). A listed path's 405 names the methods it is served with, and a listed
// path is served.
func TestRESTListener_APathNoMethodIsServedOnIs400InEveryMethod(t *testing.T) {
	callerErrors := &metricCounter{}
	common.SetErrorMetricsCallback(callerErrors.callback())
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	app, calls := cosmosHubRESTApp(t, tonRESTParser(t), common.ConsumerCmdFlags{})

	refused := []struct{ method, path string }{
		{http.MethodGet, "/notInTheSpec"},
		{http.MethodPost, "/notInTheSpec"},
		{http.MethodGet, "/"},
		{http.MethodHead, "/notInTheSpec"},
		{http.MethodPut, "/notInTheSpec"},
		{http.MethodPatch, "/notInTheSpec"},
		{http.MethodDelete, "/notInTheSpec"},
		{"PROPFIND", "/notInTheSpec"},
	}
	for _, tc := range refused {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			status, header, body := testApp(t, app, httptest.NewRequest(tc.method, tc.path, nil))
			require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
			require.Empty(t, header.Values(fiber.HeaderAllow), "no 405, so no Allow")
			require.NotEmpty(t, header.Get(common.GUID_HEADER_NAME))
			if tc.method != http.MethodHead {
				require.Equal(t, "This path is not served.", requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused))
			}
		})
	}
	callerErrors.mu.Lock()
	require.Equal(t, len(refused), callerErrors.count, "each refusal is counted once")
	require.Equal(t, common.RouterErrorUserInvalidRequest.Name, callerErrors.last.name)
	require.Equal(t, common.ErrorSourceClient, callerErrors.last.source)
	require.Equal(t, spectypes.APIInterfaceRest, callerErrors.last.apiInterface)
	callerErrors.mu.Unlock()

	status, header, body := testApp(t, app, httptest.NewRequest(http.MethodPut, "/getMasterchainInfo", nil))
	require.Equal(t, http.StatusMethodNotAllowed, status, "body: %s", body)
	require.Equal(t, "GET, HEAD", header.Get(fiber.HeaderAllow), "the methods the listed path is served with")
	require.Equal(t, "This path is not served with HTTP PUT.", requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused))
	require.Empty(t, calls.sent(), "no provider is asked")

	status, _, body = testApp(t, app, httptest.NewRequest(http.MethodGet, "/getMasterchainInfo", nil))
	require.Equal(t, http.StatusOK, status, "a listed path is served: %s", body)
	require.Equal(t, []string{http.MethodGet}, calls.sent())
}

// /favicon.ico answers GET and HEAD itself. Any other method there is refused in the router's own
// reply, with Router-Guid and the CORS headers (it got a bare 405), and its Allow is the favicon
// route's, GET and HEAD, not the methods the spec would serve the path with (it named GET, HEAD,
// POST). A POST there is refused too: it is not relayed. No provider is asked.
func TestRESTListener_AnotherMethodOnTheFaviconIsTheRoutersReply(t *testing.T) {
	app, calls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true), corsFlags)
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		req := httptest.NewRequest(method, "/favicon.ico", nil)
		req.Header.Set(fiber.HeaderOrigin, "https://app.example")
		status, header, body := testApp(t, app, req)
		require.Equal(t, http.StatusMethodNotAllowed, status, "%s body: %s", method, body)
		require.Equal(t, "GET, HEAD", header.Get(fiber.HeaderAllow), method)
		require.Equal(t, "This path is not served with HTTP "+method+".", requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused))
		requireCORS(t, header)
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		status, header, _ := testApp(t, app, httptest.NewRequest(method, "/favicon.ico", nil))
		require.Equal(t, http.StatusNoContent, status, "%s keeps the favicon route's answer", method)
		require.Empty(t, header.Values(fiber.HeaderAllow))
	}
	require.Empty(t, calls.sent())
}

// The other listeners keep the favicon route's own answer to any method (MAG-5255 changes REST only).
func TestCreateAndSetupBaseAppListener_TheFaviconRouteAnswersEveryMethodElsewhere(t *testing.T) {
	app := createAndSetupBaseAppListener(common.ConsumerCmdFlags{}, "/health", alwaysHealthyReporter{}, false)
	response, err := app.Test(httptest.NewRequest(http.MethodPut, "/favicon.ico", nil))
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusMethodNotAllowed, response.StatusCode)
	require.Equal(t, "GET, HEAD, OPTIONS", response.Header.Get(fiber.HeaderAllow))
}

// A HEAD is served as its GET path by path: only a path with a HEAD api of its own is sent to the node
// as a HEAD. One HEAD api in the spec does not stop every other path's HEAD from being its GET.
func TestRestParseMsg_AHeadIsItsGetUnlessThePathHasAHeadApi(t *testing.T) {
	const headPath = "/cosmos/base/tendermint/v1beta1/node_info"
	parser := cosmosHubRESTParserWith(t, func(spec *spectypes.Spec) {
		spec.ApiCollections = append(spec.ApiCollections, &spectypes.ApiCollection{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodHead},
			Apis: []*spectypes.Api{{
				Name: headPath, Enabled: true, ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserFunc: spectypes.PARSER_FUNC_DEFAULT, ParserArg: []string{"latest"}},
			}},
		})
	})
	own, err := parser.ParseMsg(headPath, nil, http.MethodHead, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, http.MethodHead, own.GetApiCollection().CollectionData.Type, "the path's own HEAD api")

	other, err := parser.ParseMsg(latestBlockPath, nil, http.MethodHead, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, http.MethodGet, other.GetApiCollection().CollectionData.Type, "any other path's HEAD is its GET")
	restParser, isREST := parser.(*RestChainParser)
	require.True(t, isREST, "the REST spec's parser is the REST parser")
	require.Equal(t, []string{http.MethodGet, http.MethodHead, http.MethodPost}, restParser.AllowedMethods(latestBlockPath))
}

// A method that only a disabled collection declares is refused (ticket 5931): on REST, with 400 and
// REQUEST_REFUSED.
func TestRESTListener_AMethodADisabledCollectionDeclaresIs400(t *testing.T) {
	parser := cosmosHubRESTParserWith(t, func(spec *spectypes.Spec) {
		spec.ApiCollections = append(spec.ApiCollections, &spectypes.ApiCollection{
			Enabled:        false,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet, AddOn: "debug"},
			Apis:           []*spectypes.Api{{Name: "/debug/vars", Enabled: true, ComputeUnits: 10}},
		})
	})
	app, calls := cosmosHubRESTApp(t, parser, common.ConsumerCmdFlags{})
	status, header, body := testApp(t, app, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
	require.Equal(t, "This API is disabled on this router.", requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused))
	require.Empty(t, calls.sent())
}
