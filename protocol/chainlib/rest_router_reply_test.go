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
	"strings"
	"sync/atomic"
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

// cosmosHubParsingRelay is a relay that parses each request with parser (COSMOSHUB's REST spec),
// refuses what the parser refuses, and answers 200 for the rest; providerCalls counts the requests
// that reached it: the history rows a provider would write.
func cosmosHubParsingRelay(parser ChainParser) (relay *recordingRelaySender, providerCalls *atomic.Int64) {
	providerCalls = &atomic.Int64{}
	relay = &recordingRelaySender{send: func(call relayCall) (*common.RelayResult, error) {
		if _, err := parser.ParseMsg(call.url, []byte(call.req), call.connectionType, call.metadata, extensionslib.ExtensionInfo{}); err != nil {
			return nil, err
		}
		providerCalls.Add(1)
		return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(`{"ok":true}`)}, StatusCode: http.StatusOK}, nil
	}}
	return relay, providerCalls
}

// cosmosHubRESTApp is the REST listener's app in front of cosmosHubParsingRelay.
func cosmosHubRESTApp(t *testing.T, parser ChainParser) (app *fiber.App, providerCalls *atomic.Int64) {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	relay, providerCalls := cosmosHubParsingRelay(parser)
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	listener := NewRestChainListener(context.Background(), &routersession.RPCEndpoint{
		NetworkAddress: "127.0.0.1:0", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, HealthCheckPath: common.DEFAULT_HEALTH_PATH,
	}, relay, alwaysHealthyReporter{}, logger)
	return listener.newApp(context.Background(), common.ConsumerCmdFlags{}), providerCalls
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

// MAG-5255 T1, decision R-D4, and MAG-3525 for HEAD. A method the spec has no collection for is
// refused before any provider is asked: 405, Allow with the methods the path is served with, and
// REQUEST_REFUSED. COSMOSHUB serves REST with GET and POST. A PUT, a PATCH, a DELETE and a HEAD of a
// path its GET collection lists used to get 501 (HEAD and PUT) or 204 with nothing done (DELETE). A
// GET in the same test reaches the provider.
func TestRESTListener_AMethodTheSpecHasNoCollectionForIs405(t *testing.T) {
	app, providerCalls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true))
	const path = "/cosmos/base/tendermint/v1beta1/blocks/latest"

	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			status, header, body := testApp(t, app, httptest.NewRequest(method, path, strings.NewReader(`{"x":1}`)))
			require.Equal(t, http.StatusMethodNotAllowed, status, "body: %s", body)
			require.Equal(t, "GET, POST", header.Get(fiber.HeaderAllow))
			require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, header.Get(fiber.HeaderContentType))
			if method == http.MethodHead {
				require.Empty(t, body, "a HEAD reply has no body")
				require.NotEmpty(t, header.Get(common.GUID_HEADER_NAME))
				return
			}
			message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
			require.Equal(t, "This path is not served with HTTP "+method+".", message)
		})
	}
	require.Zero(t, providerCalls.Load(), "no provider is asked")

	status, _, body := testApp(t, app, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, status, "body: %s", body)
	require.EqualValues(t, 1, providerCalls.Load(), "the GET reaches the provider")

	optionsStatus, _, _ := testApp(t, app, httptest.NewRequest(http.MethodOptions, path, nil))
	require.Equal(t, http.StatusNoContent, optionsStatus, "OPTIONS stays the CORS preflight")
}

// A body over the size limit is the router's refusal: 400 and REQUEST_REFUSED, where the web
// framework answered 413 with a plain-text body before any handler ran. Nothing is relayed. The
// framework refuses on the Content-Length alone, before it reads any of the body, so the request is
// sent as its headers over a raw connection, as a client's would arrive.
func TestRESTListener_ABodyOverTheSizeLimitIs400(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	relay, providerCalls := cosmosHubParsingRelay(cosmosHubRESTParser(t, true))
	addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceRest, relay)

	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = fmt.Fprintf(conn, "POST /cosmos/tx/v1beta1/txs HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", addr, fiber.DefaultBodyLimit+1)
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusBadRequest, resp.StatusCode, "body: %s", body)
	message := requireRESTRouterReply(t, body, resp.Header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, fmt.Sprintf("The request body is larger than the %d bytes the router accepts.", fiber.DefaultBodyLimit), message)
	require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, resp.Header.Get(fiber.HeaderContentType))
	require.Zero(t, providerCalls.Load(), "nothing is relayed")
	require.Empty(t, relay.sends(), "no handler ran")

	app, atTheLimit := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true))
	status, _, atTheLimitBody := testApp(t, app, httptest.NewRequest(http.MethodPost, "/cosmos/tx/v1beta1/txs", strings.NewReader(strings.Repeat("a", fiber.DefaultBodyLimit))))
	require.Equal(t, http.StatusOK, status, "a body at the limit is relayed: %.200s", atTheLimitBody)
	require.EqualValues(t, 1, atTheLimit.Load())
}

// The framework's other refusals keep its own answer: only the body limit is the router's.
func TestRESTFrameworkErrorHandler_KeepsTheFrameworksOtherAnswers(t *testing.T) {
	app := fiber.New(fiber.Config{ErrorHandler: restFrameworkErrorHandler})
	app.Get("/*", func(*fiber.Ctx) error { return fiber.ErrTeapot })
	status, _, body := testApp(t, app, httptest.NewRequest(http.MethodGet, "/x", nil))
	require.Equal(t, http.StatusTeapot, status)
	require.Equal(t, fiber.ErrTeapot.Message, string(body))
}

// A request for an api the spec switches off is refused with 400 and REQUEST_REFUSED, where it got
// a masked 500. Its path's Allow leaves the switched-off method out.
func TestRESTListener_AnApiTheSpecSwitchesOffIs400(t *testing.T) {
	const path = "/cosmos/base/tendermint/v1beta1/blocks/latest"
	parser := cosmosHubRESTParserWith(t, func(spec *spectypes.Spec) {
		switched := 0
		for _, collection := range spec.ApiCollections {
			if collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest || collection.CollectionData.Type != http.MethodGet {
				continue
			}
			for _, api := range collection.Apis {
				if api.Name == path {
					api.Enabled = false
					switched++
				}
			}
		}
		require.Equal(t, 1, switched)
	})
	app, providerCalls := cosmosHubRESTApp(t, parser)

	status, header, body := testApp(t, app, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
	message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, "This API is disabled on this router.", message)

	status, header, _ = testApp(t, app, httptest.NewRequest(http.MethodPut, path, nil))
	require.Equal(t, http.StatusMethodNotAllowed, status)
	require.Equal(t, http.MethodPost, header.Get(fiber.HeaderAllow), "a switched-off GET does not serve the path")
	require.Zero(t, providerCalls.Load())
}

// A path the parser cannot read (an invalid percent-escape) is refused with 400 and REQUEST_REFUSED,
// where it got a masked 500.
func TestRESTListener_APathThatCannotBeReadIs400(t *testing.T) {
	app, providerCalls := cosmosHubRESTApp(t, cosmosHubRESTParser(t, true))
	req := httptest.NewRequest(http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/latest", nil)
	req.URL.RawPath, req.URL.Path = "/cosmos/%zz", "/cosmos/%zz"
	req.RequestURI = "/cosmos/%zz"
	status, header, body := testApp(t, app, req)
	require.Equal(t, http.StatusBadRequest, status, "body: %s", body)
	message := requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), RouterReplyRequestRefused)
	require.Equal(t, "The request path cannot be read.", message)
	require.Zero(t, providerCalls.Load())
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

// The parser names the methods a path is served with when it refuses one: a GET-listed path is
// served by GET and, as an unlisted read, by POST; HEAD never.
func TestRestParseMsg_AMethodWithNoCollectionNamesTheServedMethods(t *testing.T) {
	parser := cosmosHubRESTParser(t, true)
	for _, method := range []string{http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead} {
		_, err := parser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/latest", nil, method, nil, extensionslib.ExtensionInfo{})
		require.ErrorIs(t, err, common.APINotSupportedError, method)
		var notAllowed *RESTMethodNotAllowedError
		require.ErrorAs(t, err, &notAllowed, method)
		require.Equal(t, method, notAllowed.Method)
		require.Equal(t, []string{http.MethodGet, http.MethodPost}, notAllowed.Allow, method)
	}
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

func restRouterReplyCases() []restRouterReplyCase {
	// A transport cause that names an address: no reply may carry it.
	const cause = `Post "https://node.example.com/v2/SECRETKEY": dial tcp 10.0.0.1:443: connect: connection refused`
	noAnswer := func(status int, cf common.ClientFacingError) *common.RelayResult {
		cf.Cause = cause
		return &common.RelayResult{StatusCode: status, ClientFacing: &cf}
	}
	return []restRouterReplyCase{
		{"a named provider not configured", nil, routersession.SelectedProviderNotConfiguredError, http.StatusBadRequest, RouterReplyRequestRefused, routersession.SelectedProviderNotConfiguredError.Error()},
		{"an api switched off", nil, common.APIDisabledError, http.StatusBadRequest, RouterReplyRequestRefused, "This API is disabled on this router."},
		{"a path that cannot be read", nil, fmt.Errorf("%w: %w", ErrRESTRequestPathUnreadable, errors.New(`parse "/%zz": invalid URL escape "%zz"`)), http.StatusBadRequest, RouterReplyRequestRefused, "The request path cannot be read."},
		{"the pinned provider cannot be asked", &common.RelayResult{}, fmt.Errorf("selection: %w", routersession.SelectedProviderUnavailableError), http.StatusInternalServerError, RouterReplyProviderUnavailable, "The selected provider cannot be asked."},
		{"no provider can serve it", &common.RelayResult{}, fmt.Errorf("relay: %w", routersession.PairingListEmptyError), http.StatusServiceUnavailable, RouterReplyNoProviders, "No provider can serve this request."},
		{"no provider answered: refused", noAnswer(http.StatusBadGateway, common.ClientFacingError{RouterErrorCode: 1002, RouterErrorName: "PROTOCOL_CONNECTION_REFUSED"}), errors.New(cause), http.StatusBadGateway, RouterReplyNoProviderAnswer, "No provider answered this request."},
		{"no provider answered: timed out", noAnswer(http.StatusGatewayTimeout, common.ClientFacingError{TimedOut: true, Timeout: 10 * time.Second, RouterErrorCode: 1007, RouterErrorName: "PROTOCOL_CONTEXT_DEADLINE"}), errors.New(cause), http.StatusGatewayTimeout, RouterReplyNoProviderAnswer, "No provider answered this request within 10s."},
		{"no provider answered: timed out, no timeout known", noAnswer(http.StatusGatewayTimeout, common.ClientFacingError{TimedOut: true}), errors.New(cause), http.StatusGatewayTimeout, RouterReplyNoProviderAnswer, "No provider answered this request within its timeout."},
		{"a write whose outcome is unknown", &common.RelayResult{StatusCode: http.StatusInternalServerError}, writeOutcomeUnknown{}, http.StatusInternalServerError, RouterReplyOutcomeUnknown, writeOutcomeUnknownSentence},
		{"a write whose outcome is unknown, wrapped beside a pairing that ran out", &common.RelayResult{}, fmt.Errorf("relay: %w: %w", writeOutcomeUnknown{}, routersession.PairingListEmptyError), http.StatusInternalServerError, RouterReplyOutcomeUnknown, writeOutcomeUnknownSentence},
		{"a write whose outcome is unknown, beside a no-answer", noAnswer(http.StatusGatewayTimeout, common.ClientFacingError{TimedOut: true}), writeOutcomeUnknown{}, http.StatusInternalServerError, RouterReplyOutcomeUnknown, writeOutcomeUnknownSentence},
		{"anything else", nil, errors.New(cause), http.StatusInternalServerError, RouterReplyRouterFault, "The router could not complete this request."},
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
				require.False(t, reply.fromUpstream)
				require.False(t, reply.listenerAnswer, "the failure line is written")
				require.Equal(t, guid, reply.guid, "Router-Guid")
				require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, reply.contentType)
				message := requireRESTRouterReply(t, reply.body, reply.guid, tc.code)
				require.Equal(t, tc.message, message)
				for _, leaked := range []string{"node.example.com", "SECRETKEY", "10.0.0.1", "dial tcp", "connection refused"} {
					require.NotContains(t, string(reply.body), leaked)
				}
			})
		}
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
			require.Equal(t, nodeBody, reply.body)
			require.Equal(t, "text/html", reply.contentType)
			require.Empty(t, reply.guid)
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
			status, header, body := testApp(t, app, httptest.NewRequest(http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/latest", nil))
			require.Equal(t, tc.status, status, "body: %s", body)
			require.Equal(t, tc.message, requireRESTRouterReply(t, body, header.Get(common.GUID_HEADER_NAME), tc.code))
		})
	}
}
