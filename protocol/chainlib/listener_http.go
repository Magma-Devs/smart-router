package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
)

// httpRelayRequest is what one listener handler reads off the request: what it hands SendRelay
// and what its log lines print.
type httpRelayRequest struct {
	path           string // the request path, as the handler's received line names it
	url            string // SendRelay's url argument
	body           string // the relayed body, also the request on the debug-level success line
	loggedBody     string // the body as the received and failure lines print it (relayBodyForLog); relayHTTP sets it for a line it writes
	connectionType string // SendRelay's connection type
	logMethod      string // the method on the in/out line
	logPath        string // the path on the in/out line
	// opaqueBody is set for a body no log line reads as text, which the lines print as its length
	// only: on REST, one that is neither JSON nor a form (rpcInterfaceMessages.RESTBodyIsOpaque,
	// MAG-5256), such as Aptos's BCS write. logSafe never sees it.
	opaqueBody bool
}

// httpRelaySpec is what differs between the listeners' HTTP handlers. relayHTTP is the rest:
// detached headers, the GUID, analytics, the relay, the metric, the masked error envelope and
// the reply.
type httpRelaySpec struct {
	request func(fiberCtx fiber.Ctx) httpRelayRequest
	// logReceived writes the handler's "request received" line, at debug: relayHTTP calls it only
	// when debug is enabled.
	logReceived func(ctx context.Context, guid uint64, msgSeed, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata)
	// logModule names the in/out lines LogRequestAndResponse writes.
	logModule string
	// answerError may answer a relay error before the masked envelope; handled false falls through.
	answerError func(ctx context.Context, fiberCtx fiber.Ctx, err error, reply *pairingtypes.RelayReply) (handled bool, sendErr error)
	// refusal answers a request the router declined by one of its own limits (MAG-4577): the
	// status, the body, the reply text for the failure line, and the headers the reply carries
	// beside Router-Guid (Router-Write-Outcome on a refused write, MAG-5120); ok false falls through.
	// Unlike answerError, relayHTTP writes the failure line for it, with the cut body (MAG-4454).
	refusal func(err error, msgSeed string) (status int, body []byte, loggedReply string, headers map[string]string, ok bool)
	// failed is how the listener answers a failed request; its WebSocket frames use the same one.
	failed failedRelayShape
	// replyBody rewrites a successful reply's body; nil sends it as the relay returned it.
	replyBody func(data []byte) []byte
	// untypedReplyContentType is the Content-Type of a node's reply whose headers name none, read
	// off its body, "" for none: REST's (restUntypedReplyContentType). nil keeps the listener's
	// application/json, the type of every body JSON-RPC, Tendermint RPC and GraphQL relay.
	untypedReplyContentType func(body []byte) string
	// testMode logs every request's URI and headers (common.IsTestMode).
	testMode bool
	// debugRelays logs whole request bodies instead of their cut form (--debug-relays).
	debugRelays bool
	// logSafe rewrites a request or reply body for the log lines, before any cut; nil logs it as
	// is. The GraphQL listener takes a write's signed bytes out (MAG-5122).
	logSafe func(body string) string
}

// logged is body as relayHTTP's log lines print it: through logSafe.
func (spec httpRelaySpec) logged(body string) string {
	if spec.logSafe == nil {
		return body
	}
	return spec.logSafe(body)
}

// loggedRequest is req's body as relayHTTP's log lines print it before any cut: through logSafe, or
// only its length when the body is opaque (httpRelayRequest.opaqueBody).
func (spec httpRelaySpec) loggedRequest(req httpRelayRequest) string {
	if req.opaqueBody {
		return rpcInterfaceMessages.OpaqueBodyForLog(len(req.body))
	}
	return spec.logged(req.body)
}

// loggedReplyTo is a reply body to req as relayHTTP's lines print it: an opaque request's body taken
// out of it first (rpcInterfaceMessages.RedactOpaqueBody), since a node can echo the request it
// refused and logSafe does not read binary, then through logSafe.
func (spec httpRelaySpec) loggedReplyTo(req httpRelayRequest, body string) string {
	if req.opaqueBody {
		body = rpcInterfaceMessages.RedactOpaqueBody(body, []byte(req.body))
	}
	return spec.logged(body)
}

// loggedBody is req's body as the received and failure lines print it: loggedRequest, then cut
// unless --debug-relays (relayBodyForLog).
func (spec httpRelaySpec) loggedBody(req httpRelayRequest) string {
	return relayBodyForLog(spec.loggedRequest(req), spec.debugRelays)
}

// relayHTTP is the handler every HTTP listener route relays through.
func (apil *chainListenerBase) relayHTTP(spec httpRelaySpec) fiber.Handler {
	chainID := apil.endpoint.ChainID
	apiInterface := apil.endpoint.ApiInterface
	return func(fiberCtx fiber.Ctx) error {
		fiberCtx.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
		startTime := time.Now()
		req := spec.request(fiberCtx)
		dappID := extractDappIDFromFiberContext(fiberCtx)
		analytics := metrics.NewRelayAnalytics(dappID, chainID, apiInterface)
		analytics.SetProcessingTimestampBeforeRelay(startTime)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		guid := utils.GenerateUniqueIdentifier()
		ctx = utils.WithUniqueIdentifier(ctx, guid)
		msgSeed := strconv.FormatUint(guid, 10)
		if spec.testMode {
			apil.logger.LogTestMode(fiberCtx)
		}

		// Detached copies: fiber hands out strings that alias the per-connection buffer, and the
		// relay keeps some of these past the reply (MAG-3881).
		metadataValues := detachedReqHeaders(fiberCtx)
		ctx = utils.ExtractWantedHeadersFromCachedMap(metadataValues, ctx)
		userIp := GetHeaderFromCachedMap(metadataValues, common.IP_FORWARDING_HEADER_NAME, fiberCtx.IP())
		headers := convertToMetadataMap(metadataValues)
		// A body holds what the client sent, a signed transaction included; the received and
		// failure lines carry its cut form unless --debug-relays (MAG-4454). It is cut, and the
		// received line's headers redacted, only for a line that is written.
		if utils.IsDebugEnabled() {
			req.loggedBody = spec.loggedBody(req)
			spec.logReceived(ctx, guid, msgSeed, dappID, req, headers)
		}

		relayResult, err := apil.relaySender.SendRelay(ctx, req.url, req.body, req.connectionType, dappID, userIp, analytics, headers)
		reply := relayResult.GetReply()
		apil.logger.AddMetricForHttp(analytics, err, metadataValues)
		if err != nil {
			if spec.answerError != nil {
				if handled, sendErr := spec.answerError(ctx, fiberCtx, err, reply); handled {
					return sendErr
				}
			}
			if spec.refusal != nil {
				if status, body, loggedReply, headers, ok := spec.refusal(err, msgSeed); ok {
					apil.logger.LogRequestAndResponse(spec.logModule, true, req.logMethod, req.logPath, spec.loggedBody(req), loggedReply, msgSeed, time.Since(startTime), err)
					fiberCtx.Status(status)
					// A refusal is made before any provider is asked, so no relay ran to put the
					// request's headers on it. The request id goes on here, the one the body's guid
					// and the router's log lines carry (MAG-4351).
					fiberCtx.Set(common.GUID_HEADER_NAME, msgSeed)
					for name, value := range headers {
						fiberCtx.Set(name, value)
					}
					return addHeadersAndSendBytes(fiberCtx, reply.GetMetadata(), body)
				}
			}
			// The same rules answer the listener's WebSocket frames (failedRelayReplyFor). The
			// request log records what the client is sent.
			failed := failedRelayReplyFor(relayResult, err, msgSeed, fiberCtx.Body(), spec.failed, apil.logger)
			if !failed.listenerAnswer {
				apil.logger.LogRequestAndResponse(spec.logModule, true, req.logMethod, req.logPath, spec.loggedBody(req), loggedReply(spec.loggedReplyTo(req, string(failed.body))), msgSeed, time.Since(startTime), err)
			}
			return sendFailedRelayReply(fiberCtx, failed, reply.GetMetadata(), spec.untypedReplyContentType)
		}

		response := reply.Data
		if spec.replyBody != nil {
			response = spec.replyBody(response)
		}
		// LogRequestAndResponse writes a success at debug level only. Go evaluates arguments
		// eagerly, so without the gate every reply body would be copied into a string that is
		// never printed.
		loggedRequest, loggedResponse := req.body, ""
		if utils.IsDebugEnabled() {
			loggedRequest, loggedResponse = spec.loggedRequest(req), spec.loggedReplyTo(req, string(response))
		}
		apil.logger.LogRequestAndResponse(spec.logModule, false, req.logMethod, req.logPath, loggedRequest, loggedResponse, msgSeed, time.Since(startTime), nil)
		if relayResult.GetStatusCode() != 0 {
			setReplyStatus(fiberCtx, relayResult.StatusCode)
		}
		replyHeaders, _ := labelUntypedReply(fiberCtx, spec.untypedReplyContentType, reply.GetMetadata(), response)
		return addHeadersAndSendBytes(fiberCtx, replyHeaders, response)
	}
}

// refusedRequestMessage reports whether err is a refusal of the request itself that every
// interface answers as a client error, and the one sentence the caller is given for it: a
// router-select-provider name that none of the router's providers carries (MAG-3800), and on gRPC a
// binary request that is not a protobuf message (MAG-5421) or a JSON request that is not JSON the
// method's message reads (MAG-5676), and cross-validation only the caller's own headers make
// impossible (ErrCrossValidationHeadersAskTooMuch, MAG-6223).
func refusedRequestMessage(err error) (message string, ok bool) {
	switch {
	case errors.Is(err, ErrCrossValidationHeadersAskTooMuch):
		return CrossValidationHeadersAskTooMuchMessage, true
	case errors.Is(err, routersession.SelectedProviderNotConfiguredError):
		// The sentinel's own text, a sentence with its full stop.
		return routersession.SelectedProviderNotConfiguredError.Error() + ".", true
	case errors.Is(err, GrpcRequestNotProtobufError):
		return GrpcRequestNotProtobufError.Error(), true
	case errors.Is(err, routersession.ErrGRPCRequestNotValidJSON):
		return routersession.ErrGRPCRequestNotValidJSON.Error(), true
	}
	return "", false
}

// refusalEnvelope is the {"Error_GUID":…,"Error":…} text a listener's errorBody reads, built for
// a router-written sentence: unlike GetUniqueGuidResponseForError it keeps the sentence in masked
// mode as well.
func refusalEnvelope(message, msgSeed string) string {
	envelope, err := json.Marshal(struct {
		ErrorGUID string `json:"Error_GUID"`
		Error     string `json:"Error"`
	}{ErrorGUID: msgSeed, Error: message})
	if err != nil {
		return message
	}
	return string(envelope)
}

// receivedAttrs are a received line's GUID and the tracing ids ctx carries, followed by the
// handler's own attributes.
func receivedAttrs(ctx context.Context, guid uint64, attrs ...utils.Attribute) []utils.Attribute {
	return append([]utils.Attribute{
		utils.LogAttr("GUID", guid),
		utils.LogAttr(utils.KEY_REQUEST_ID, ctx),
		utils.LogAttr(utils.KEY_TASK_ID, ctx),
		utils.LogAttr(utils.KEY_TRANSACTION_ID, ctx),
	}, attrs...)
}

// logReceivedWithSeedAfterDapp writes the received line the REST POST and GraphQL handlers share.
func logReceivedWithSeedAfterDapp(message string) func(context.Context, uint64, string, string, httpRelayRequest, []pairingtypes.Metadata) {
	return func(ctx context.Context, guid uint64, msgSeed, dappID string, req httpRelayRequest, headers []pairingtypes.Metadata) {
		utils.FormatDebug(message, receivedAttrs(ctx, guid,
			utils.LogAttr("path", req.path),
			utils.LogAttr("dappID", dappID),
			utils.LogAttr("msgSeed", msgSeed),
			utils.LogAttr("body", req.loggedBody),
			utils.LogAttr("headers", common.RedactMetadata(headers)),
		)...)
	}
}

// listen binds app, records the address it bound and serves until ctx ends.
func (apil *chainListenerBase) listen(ctx context.Context, app *fiber.App) {
	addrChannel := make(chan string)
	addrChannelSafe := common.NewSafeChannelSender(ctx, addrChannel)
	go func() {
		addr := <-addrChannel
		apil.listeningAddress.Store(&addr)
	}()

	listenWithRetry(ctx, app, apil.endpoint.NetworkAddress, addrChannelSafe, &apil.gate)
}

// wsListenerBase is what the two listeners that serve WebSocket subscriptions, JSON-RPC and
// Tendermint, add to chainListenerBase.
type wsListenerBase struct {
	refererData                *RefererData
	wsSubscriptionManager      WSSubscriptionManager
	websocketConnectionLimiter *WebsocketConnectionLimiter
	wsWG                       sync.WaitGroup // tracks active downstream WS goroutines for Shutdown drain
	// openWebSockets is the count wsWG holds, which a WaitGroup does not expose: it moves at each
	// wsWG.Add and wsWG.Done.
	openWebSockets atomic.Int64
}

// OpenWebSocketConnections is the number of WebSocket connections the listener's Shutdown waits
// for: an upgrade being answered, or a connection being served.
func (wsl *wsListenerBase) OpenWebSocketConnections() int64 {
	return wsl.openWebSockets.Load()
}

func newWSListenerBase(refererData *RefererData, wsSubscriptionManager WSSubscriptionManager) wsListenerBase {
	return wsListenerBase{
		refererData:                refererData,
		wsSubscriptionManager:      wsSubscriptionManager,
		websocketConnectionLimiter: &WebsocketConnectionLimiter{ipToNumberOfActiveConnections: make(map[string]int64)},
	}
}

// websocketRoutes registers /ws and /websocket on app and returns the handler that serves an upgrade,
// for a listener that also hands a bare-URL upgrade to it. name prefixes the
// opened/closed log lines; connectionType is what ParseMsg looks the subscription method up with;
// failed is how the listener's HTTP handler answers a failed request, which its frames answer by too.
//
// allow is the methods the listener serves outside a WebSocket upgrade. A request to /ws or /websocket
// that is not an upgrade is refused: a GET or HEAD the listener serves (Tendermint RPC) with 426
// Upgrade Required and Upgrade: websocket, since only the upgrade is missing
// (errWebSocketUpgradeMissing); any other method with 405 and that Allow (errWebSocketUpgradeRequired).
func (wsl *wsListenerBase) websocketRoutes(ctx context.Context, app *fiber.App, base *chainListenerBase, cmdFlags common.ConsumerCmdFlags, name, connectionType string, allow []string, failed failedRelayShape) (serveWebSocket fiber.Handler) {
	// wsWG.Add must run synchronously inside the request handler so that
	// app.ShutdownWithContext (which waits for in-flight handlers but stops
	// tracking hijacked WS connections) is guaranteed to observe the Add
	// before wsWG.Wait runs. Doing the Add inside the websocket goroutine
	// would race: the goroutine is scheduled after the connection is hijacked
	// and may not have called Add by the time Wait sees counter == 0.
	//
	// Registered per route (not app.Use) so /ws and /websocket are covered
	// uniformly without depending on fiber's mount-prefix matching.
	var callback fiber.Handler
	serveWebSocket = func(c fiber.Ctx) error {
		wsl.websocketConnectionLimiter.HandleFiberRateLimitFlags(c)
		// IsWebSocketUpgrade returns true if the client
		// requested upgrade to the WebSocket protocol.
		if !isWebSocketUpgrade(c) {
			if (c.Method() == fiber.MethodGet || c.Method() == fiber.MethodHead) && slices.Contains(allow, fiber.MethodGet) {
				// The listener serves GET, so a 405 whose Allow lists GET would contradict itself: the
				// request lacks only the upgrade (RFC 9110 section 15.5.22: a 426 names the protocol
				// in Upgrade).
				c.Set(fiber.HeaderUpgrade, "websocket")
				c.Set(fiber.HeaderConnection, fiber.HeaderUpgrade)
				return errWebSocketUpgradeMissing
			}
			c.Set(fiber.HeaderAllow, strings.Join(allow, ", "))
			return errWebSocketUpgradeRequired
		}
		wsl.wsWG.Add(1)
		wsl.openWebSockets.Add(1)
		c.Locals("allowed", true)
		err := callback(c)
		// If the upgrade did not succeed (anything other than 101 Switching
		// Protocols), the websocket goroutine will not run, so balance the Add.
		if c.Response().StatusCode() != fiber.StatusSwitchingProtocols {
			wsl.openWebSockets.Add(-1)
			wsl.wsWG.Done()
		}
		return err
	}

	chainID := base.endpoint.ChainID
	apiInterface := base.endpoint.ApiInterface
	webSocketCallback := upgradeToWebSocket(func(websocketConn *clientWebSocket) {
		defer wsl.wsWG.Done()
		defer wsl.openWebSockets.Add(-1)
		canOpenConnection, decreaseIpConnection := wsl.websocketConnectionLimiter.CanOpenConnection(websocketConn)
		defer decreaseIpConnection()
		if !canOpenConnection {
			return
		}
		rateLimitInf := websocketConn.Locals(WebSocketRateLimitHeader)
		rateLimit, assertionSuccessful := rateLimitInf.(int64)
		if !assertionSuccessful || rateLimit < 0 {
			rateLimit = 0
		}

		utils.FormatDebug(name+" websocket opened", utils.LogAttr("consumerIp", websocketConn.LocalAddr().String()))
		defer utils.FormatDebug(name+" websocket closed", utils.LogAttr("consumerIp", websocketConn.LocalAddr().String()))

		consumerWebsocketManager := NewConsumerWebsocketManager(ConsumerWebsocketManagerOptions{
			WebsocketConn:          websocketConn,
			RpcConsumerLogs:        base.logger,
			RefererMatchString:     refererMatchString,
			CmdFlags:               cmdFlags,
			ChainID:                chainID,
			ApiInterface:           apiInterface,
			ConnectionType:         connectionType,
			RefererData:            wsl.refererData,
			RelaySender:            base.relaySender,
			WsSubscriptionManager:  wsl.wsSubscriptionManager,
			WebsocketConnectionUID: strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10),
			headerRateLimit:        uint64(rateLimit),
			FailedRelay:            failed,
		})

		consumerWebsocketManager.ListenToMessages(ctx)
	})
	callback = constructFiberCallbackWithHeaderAndParameterExtraction(webSocketCallback)
	webSocketPath := func(c fiber.Ctx) error {
		if !pathIsAsSent(c) {
			return c.Next()
		}
		return serveWebSocket(c)
	}
	app.Get("/ws", webSocketPath)
	app.Get("/websocket", webSocketPath) // catching http://HOST:PORT/1/websocket requests.
	return serveWebSocket
}
