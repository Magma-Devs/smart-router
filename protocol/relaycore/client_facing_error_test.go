package relaycore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// upstream503Err is what the direct JSON-RPC sender hands the processor for a node's 503:
// the typed status error wrapped with its classification (classifyAndWrap).
func upstream503Err(body string) error {
	return common.NewRouterErrorWrapping(common.RouterErrorNodeServiceUnavailable, &routersession.HTTPStatusError{
		StatusCode: http.StatusServiceUnavailable,
		Status:     "503 Service Unavailable",
		Body:       []byte(body),
	})
}

// refusedErr is the same for a dial that was refused: net/http's *url.Error, wrapped.
func refusedErr() error {
	dial := &url.Error{Op: "Post", URL: "http://127.0.0.1:18545", Err: &net.OpError{
		Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED),
	}}
	return common.NewRouterErrorWrapping(common.RouterErrorConnectionRefused, fmt.Errorf("http request failed: %w", dial))
}

func TestClientFacingFromProtocolError_UpstreamAnswered(t *testing.T) {
	cf := clientFacingFromProtocolError(upstream503Err("down"), common.RouterErrorNodeServiceUnavailable)
	require.NotNil(t, cf)
	require.Equal(t, http.StatusServiceUnavailable, cf.UpstreamStatus)
	require.Equal(t, "503 Service Unavailable", cf.UpstreamStatusText)
	require.Equal(t, []byte("down"), cf.UpstreamBody)
	require.Equal(t, common.RouterErrorNodeServiceUnavailable.Code, cf.RouterErrorCode)
	require.Equal(t, common.RouterErrorNodeServiceUnavailable.Name, cf.RouterErrorName)
}

// MAG-4863: a node's error body goes back to the caller as is (MAG-4481). It is redacted where
// it is taken, so the reply built from it is too.
func TestClientFacingFromProtocolError_RedactsTheUpstreamBody(t *testing.T) {
	body := `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rejected by https://node.example.com/v2/KEY123SECRET"}}`
	cf := clientFacingFromProtocolError(upstream503Err(body), common.RouterErrorNodeServiceUnavailable)
	require.NotNil(t, cf)
	require.NotContains(t, string(cf.UpstreamBody), "KEY123SECRET")
	require.Contains(t, string(cf.UpstreamBody), "https://node.example.com/[redacted]", "the host stays")
	require.True(t, json.Valid(cf.UpstreamBody), "the forwarded body is still JSON")
}

// Every code that means "the upstream never answered" yields no status, and its code for the sentence.
func TestClientFacingFromProtocolError_TransportFailures(t *testing.T) {
	leaf := errors.New("dial tcp 10.0.0.1:443: connect: connection refused")
	for _, tc := range []struct {
		routerErr *common.RouterError
		status    int // 504 for a timeout, 502 otherwise (MAG-4481)
	}{
		{common.RouterErrorConnectionTimeout, http.StatusGatewayTimeout},
		{common.RouterErrorConnectionRefused, http.StatusBadGateway},
		{common.RouterErrorDNSFailure, http.StatusBadGateway},
		{common.RouterErrorTLSMismatch, http.StatusBadGateway},
		{common.RouterErrorConnectionReset, http.StatusBadGateway},
		{common.RouterErrorConnectionClosed, http.StatusBadGateway},
		{common.RouterErrorContextDeadline, http.StatusGatewayTimeout},
		{common.RouterErrorNetworkUnreachable, http.StatusBadGateway},
		// A gRPC call the router's own client could not deliver (MAG-5130).
		{common.RouterErrorProviderUnavailable, http.StatusBadGateway},
	} {
		t.Run(tc.routerErr.Name, func(t *testing.T) {
			cf := clientFacingFromProtocolError(common.NewRouterErrorWrapping(tc.routerErr, leaf), tc.routerErr)
			require.NotNil(t, cf)
			require.Zero(t, cf.UpstreamStatus)
			require.Equal(t, tc.routerErr.Code, cf.RouterErrorCode)
			require.Equal(t, tc.status, NoAnswerStatus(cf))
			require.Equal(t, tc.status == http.StatusGatewayTimeout, cf.TimedOut)
		})
	}
}

// 1043 is not a transport failure any more: nothing produces it (MAG-4481).
func TestClientFacingFromProtocolError_1043IsNotATransportFailure(t *testing.T) {
	noResponse := common.RouterErrorNoResponseTimeout
	require.EqualValues(t, 1043, noResponse.Code)
	require.Nil(t, clientFacingFromProtocolError(common.NewRouterErrorWrapping(noResponse, errors.New("x")), noResponse))
}

// The upstream's Content-Type travels with its body.
func TestClientFacingFromProtocolError_CarriesContentType(t *testing.T) {
	cf := clientFacingFromProtocolError(&routersession.HTTPStatusError{StatusCode: 520, Body: []byte("<html/>"), ContentType: "text/html"}, nil)
	require.NotNil(t, cf)
	require.Equal(t, 520, cf.UpstreamStatus)
	require.Equal(t, "text/html", cf.UpstreamContentType)
}

// Anything else keeps today's reply: no client-facing answer at all.
func TestClientFacingFromProtocolError_OtherErrorsKeepTodaysReply(t *testing.T) {
	require.Nil(t, clientFacingFromProtocolError(nil, common.RouterErrorConnectionRefused))
	// A cancel says when the router stopped waiting, not that the upstream failed.
	require.Nil(t, clientFacingFromProtocolError(
		common.NewRouterErrorWrapping(common.RouterErrorContextCanceled, context.Canceled), common.RouterErrorContextCanceled))
	require.Nil(t, clientFacingFromProtocolError(errors.New("no providers"), common.RouterErrorNoProviders))
	require.Nil(t, clientFacingFromProtocolError(errors.New("unclassified"), nil))
	// A status below 400 is not an upstream error answer.
	require.Nil(t, clientFacingFromProtocolError(&routersession.HTTPStatusError{StatusCode: http.StatusFound, Status: "302 Found"}, nil))
}

// storedProtocolResults returns the RelayResults the processor keeps for its protocol errors:
// the shared state the failure stamp must never write to.
func storedProtocolResults(t *testing.T, rp *RelayProcessor) []common.RelayResult {
	t.Helper()
	inst, ok := rp.ResultsManager.(*ResultsManagerInst)
	require.True(t, ok)
	inst.lock.RLock()
	defer inst.lock.RUnlock()
	results := make([]common.RelayResult, 0, len(inst.protocolResponseErrors.RelayErrors))
	for _, relayErr := range inst.protocolResponseErrors.RelayErrors {
		require.NotNil(t, relayErr.Response)
		results = append(results, relayErr.Response.RelayResult)
	}
	return results
}

func waitForBoth(t *testing.T, rp *RelayProcessor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = rp.WaitForResults(ctx)
}

// Every provider answered 503: the client gets 503 and the upstream's answer, on a copy.
func TestProcessingResult_Upstream503IsForwarded(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendProtocolError(rp, "provider@a", time.Millisecond, upstream503Err("node a down"))
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, upstream503Err("node b down"))
	waitForBoth(t, rp)

	result, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, result.StatusCode)
	cf := result.GetClientFacing()
	require.NotNil(t, cf)
	require.Equal(t, http.StatusServiceUnavailable, cf.UpstreamStatus)
	require.Contains(t, []string{"node a down", "node b down"}, string(cf.UpstreamBody))
	require.Equal(t, common.RouterErrorNodeServiceUnavailable.Code, cf.RouterErrorCode, "the classification is unchanged")

	for _, stored := range storedProtocolResults(t, rp) {
		require.Zero(t, stored.StatusCode, "the stored result must keep its own status")
		require.Nil(t, stored.ClientFacing, "the stored result must not be stamped")
	}
}

// No provider answered: 502 and the failure's code, on a copy.
func TestProcessingResult_TransportFailureIs502(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendProtocolError(rp, "provider@a", time.Millisecond, refusedErr())
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, refusedErr())
	waitForBoth(t, rp)

	result, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusBadGateway, result.StatusCode)
	cf := result.GetClientFacing()
	require.NotNil(t, cf)
	require.Zero(t, cf.UpstreamStatus)
	require.Equal(t, common.RouterErrorConnectionRefused.Code, cf.RouterErrorCode)

	for _, stored := range storedProtocolResults(t, rp) {
		require.Zero(t, stored.StatusCode)
		require.Nil(t, stored.ClientFacing)
	}
}

// The stamp is per call: sendRelayWithRetries calls ProcessingResult once per iteration on one
// processor, so the stored results must come out of every call as they went in.
func TestProcessingResult_ClientFacingDoesNotStick(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendProtocolError(rp, "provider@a", time.Millisecond, refusedErr())
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, refusedErr())
	waitForBoth(t, rp)
	first, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusBadGateway, first.StatusCode)

	for _, stored := range storedProtocolResults(t, rp) {
		require.Zero(t, stored.StatusCode, "a second ProcessingResult reads these again")
		require.Nil(t, stored.ClientFacing)
	}
	second, err := rp.ProcessingResult()
	require.Error(t, err)
	require.Equal(t, http.StatusBadGateway, second.StatusCode, "same inputs, same answer")
	require.NotSame(t, first, second, "each call returns its own copy")
}

// A node error beats a protocol error, as before, and is never stamped: the node's reply is
// already what the client gets.
func TestProcessingResult_NodeErrorIsPreferredAndNotStamped(t *testing.T) {
	rp, _, closer := newTwoProviderProcessor(t)
	defer closer()

	go SendNodeError(rp, "provider@a", time.Millisecond)
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, upstream503Err("node b down"))
	waitForBoth(t, rp)

	result, _ := rp.ProcessingResult()
	require.NotNil(t, result)
	require.Nil(t, result.GetClientFacing())
	require.NotEqual(t, http.StatusServiceUnavailable, result.StatusCode)
}

func TestGetClientFacing_NilSafe(t *testing.T) {
	var rr *common.RelayResult
	require.Nil(t, rr.GetClientFacing())
}

func vendor503Err(statusLine string) error {
	return common.NewRouterErrorWrapping(common.RouterErrorNodeServiceUnavailable, &routersession.HTTPStatusError{
		StatusCode: http.StatusServiceUnavailable,
		Status:     statusLine,
	})
}

// Two vendors that word their 503 differently are still the same error to the picker, so the
// 503 majority wins over a lone refused connection every time. Before the error text was made
// canonical, the picker chose between the three at random and about one request in nine got
// the 502 "no answer from upstream" although two nodes had answered (MAG-4218).
func TestGetBestErrorMessageForUser_MixedVendor503sStayOneMajority(t *testing.T) {
	errs := []RelayError{
		{Err: vendor503Err("503 Service Temporarily Unavailable"), ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@nginx"}, RouterError: common.RouterErrorNodeServiceUnavailable},
		{Err: vendor503Err("503 Service Unavailable"), ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@go"}, RouterError: common.RouterErrorNodeServiceUnavailable},
		{Err: refusedErr(), ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@refused"}, RouterError: common.RouterErrorConnectionRefused},
	}
	// The map the picker groups by is iterated in random order, so one run proves nothing.
	for i := 0; i < 200; i++ {
		picked := (&RelayErrors{RelayErrors: errs}).GetBestErrorMessageForUser()
		require.NotEqual(t, "provider@refused", picked.ProviderInfo.ProviderAddress, "iteration %d", i)
	}
}

// End to end through the processor: the client gets 503 and one of the vendors' own status
// lines, never the canonical text the router decided on.
func TestProcessingResult_MixedVendor503sForwardTheVendorsLine(t *testing.T) {
	for i := 0; i < 20; i++ {
		rp, _, closer := newTwoProviderProcessor(t)
		go SendProtocolError(rp, "provider@a", time.Millisecond, vendor503Err("503 Service Temporarily Unavailable"))
		go SendProtocolError(rp, "provider@b", 2*time.Millisecond, vendor503Err("503 Service Unavailable"))
		waitForBoth(t, rp)

		result, err := rp.ProcessingResult()
		closer()
		require.Error(t, err)
		require.Equal(t, http.StatusServiceUnavailable, result.StatusCode)
		cf := result.GetClientFacing()
		require.NotNil(t, cf)
		require.Contains(t, []string{"503 Service Temporarily Unavailable", "503 Service Unavailable"}, cf.UpstreamStatusText)
	}
}

// One upstream answered 503 and the other refused the connection: a one-to-one tie the majority
// pick breaks at random. The client gets the upstream's 503 whichever error arrives first, never
// the 502 "no answer from upstream" (MAG-4218).
func TestProcessingResult_UpstreamAnswerBeatsTransportFailure(t *testing.T) {
	for _, answerFirst := range []bool{true, false} {
		answerDelay, refusedDelay := time.Millisecond, 2*time.Millisecond
		if !answerFirst {
			answerDelay, refusedDelay = refusedDelay, answerDelay
		}
		for i := 0; i < 50; i++ {
			rp, _, closer := newTwoProviderProcessor(t)
			go SendProtocolError(rp, "provider@a", answerDelay, upstream503Err("node a down"))
			go SendProtocolError(rp, "provider@b", refusedDelay, refusedErr())
			waitForBoth(t, rp)

			result, err := rp.ProcessingResult()
			closer()
			require.Error(t, err)
			require.Equal(t, http.StatusServiceUnavailable, result.StatusCode, "answer first: %v", answerFirst)
			cf := result.GetClientFacing()
			require.NotNil(t, cf)
			require.Equal(t, "node a down", string(cf.UpstreamBody))
		}
	}
}

// A transport failure is the reply only when every attempt failed in transport: next to any
// other error, that error's reply stands, whichever arrives first.
func TestReplyProtocolError_TransportFailureIsTheLastResort(t *testing.T) {
	answered := RelayError{Err: upstream503Err("node a down"), RouterError: common.RouterErrorNodeServiceUnavailable}
	refused := RelayError{Err: refusedErr(), RouterError: common.RouterErrorConnectionRefused}
	other := RelayError{Err: errors.New("no providers"), RouterError: common.RouterErrorNoProviders}

	for _, picked := range []RelayError{answered, refused, other} {
		require.Equal(t, answered.Err, replyProtocolError(picked, []RelayError{refused, other, answered}).Err)
	}
	require.Equal(t, other.Err, replyProtocolError(refused, []RelayError{refused, other}).Err)
	require.Equal(t, refused.Err, replyProtocolError(refused, []RelayError{refused, refused}).Err)
}

// timeoutErr is a dial or request that ran out of time: no upstream answered, and the reply is 504.
func timeoutErr() error {
	return common.NewRouterErrorWrapping(common.RouterErrorContextDeadline, fmt.Errorf("http request failed: %w", context.DeadlineExceeded))
}

// A refused connection next to a timeout is a one-to-one tie between two no-answers, which the
// majority pick breaks at random. The timeout wins, so the client gets 504 on every run, whichever
// arrives first. Before the fix this gave 502 on about 33 runs in 40 and 504 on the rest.
func TestProcessingResult_ATimeoutBeatsARefusedConnection(t *testing.T) {
	for _, timeoutFirst := range []bool{true, false} {
		timeoutDelay, refusedDelay := time.Millisecond, 2*time.Millisecond
		if !timeoutFirst {
			timeoutDelay, refusedDelay = refusedDelay, timeoutDelay
		}
		for i := 0; i < 40; i++ {
			rp, _, closer := newTwoProviderProcessor(t)
			go SendProtocolError(rp, "provider@a", refusedDelay, refusedErr())
			go SendProtocolError(rp, "provider@b", timeoutDelay, timeoutErr())
			waitForBoth(t, rp)

			result, err := rp.ProcessingResult()
			closer()
			require.Error(t, err)
			require.Equal(t, http.StatusGatewayTimeout, result.StatusCode, "timeout first: %v, run %d", timeoutFirst, i)
			require.True(t, result.GetClientFacing().TimedOut)
		}
	}
}

// Among the no-answers a timeout ranks first, and both still lose to any other error.
func TestReplyProtocolError_ATimeoutBeatsOtherTransportFailures(t *testing.T) {
	refused := RelayError{Err: refusedErr(), RouterError: common.RouterErrorConnectionRefused}
	timedOut := RelayError{Err: timeoutErr(), RouterError: common.RouterErrorContextDeadline}
	other := RelayError{Err: errors.New("no providers"), RouterError: common.RouterErrorNoProviders}

	require.Equal(t, timedOut.Err, replyProtocolError(refused, []RelayError{refused, refused, timedOut}).Err)
	require.Equal(t, timedOut.Err, replyProtocolError(timedOut, []RelayError{timedOut, refused}).Err)
	require.Equal(t, other.Err, replyProtocolError(timedOut, []RelayError{timedOut, other}).Err)
}

func upstream429RelayError(body string) RelayError {
	return RelayError{
		Err:         common.NewRouterErrorWrapping(common.RouterErrorNodeRateLimited, &routersession.HTTPStatusError{StatusCode: http.StatusTooManyRequests, Body: []byte(body)}),
		RouterError: common.RouterErrorNodeRateLimited,
	}
}

// A fault beats a throttle: one upstream's 503 next to two 429s is the 503, whatever the majority
// (MAG-4638). A 429 still beats router text and a transport failure, and all-429 stays 429.
func TestReplyProtocolError_FaultBeatsThrottle(t *testing.T) {
	answered := RelayError{Err: upstream503Err("node a down"), RouterError: common.RouterErrorNodeServiceUnavailable}
	throttled := upstream429RelayError("quota")
	refused := RelayError{Err: refusedErr(), RouterError: common.RouterErrorConnectionRefused}
	other := RelayError{Err: errors.New("no providers"), RouterError: common.RouterErrorNoProviders}

	require.Equal(t, answered.Err, replyProtocolError(throttled, []RelayError{throttled, throttled, answered}).Err)
	require.Equal(t, throttled.Err, replyProtocolError(refused, []RelayError{refused, throttled}).Err)
	require.Equal(t, throttled.Err, replyProtocolError(other, []RelayError{other, other, throttled}).Err)
	require.Equal(t, throttled.Err, replyProtocolError(throttled, []RelayError{throttled, throttled}).Err)
}

// End to end through the processor: a retry round of 429s does not outvote the 503 an earlier
// attempt got, whichever arrives first.
func TestProcessingResult_A503BeatsTwo429s(t *testing.T) {
	for _, answerFirst := range []bool{true, false} {
		answerDelay, throttleDelay := time.Millisecond, 2*time.Millisecond
		if !answerFirst {
			answerDelay, throttleDelay = throttleDelay, answerDelay
		}
		rp, usedProviders, closer := newTwoProviderProcessor(t)
		go SendProtocolError(rp, "provider@a", answerDelay, upstream503Err("node a down"))
		go SendProtocolError(rp, "provider@b", throttleDelay, upstream429RelayError("quota").Err)
		waitForBoth(t, rp)
		startBatch(t, usedProviders, "provider@c")
		go SendProtocolError(rp, "provider@c", time.Millisecond, upstream429RelayError("quota").Err)
		waitForBoth(t, rp)

		result, err := rp.ProcessingResult()
		closer()
		require.Error(t, err)
		require.Equal(t, http.StatusServiceUnavailable, result.StatusCode, "answer first: %v", answerFirst)
		require.Equal(t, "node a down", string(result.GetClientFacing().UpstreamBody))
	}
}

// encodedUpstream503Err is the error a sender builds for a node's 503 sent in coding
// (routersession.NewHTTPStatusError), wrapped with its classification.
func encodedUpstream503Err(coding string, body []byte) error {
	httpErr := routersession.NewHTTPStatusError(http.StatusServiceUnavailable, "503 Service Unavailable",
		http.Header{"Content-Type": {"application/json"}, "Content-Encoding": {coding}}, body)
	return common.NewRouterErrorWrapping(common.RouterErrorNodeServiceUnavailable, httpErr)
}

// MAG-6466: a node's answer in a content coding is masked on its decoded body. With nothing masked
// the reply forwards the node's bytes in the node's coding; with a secret masked it forwards the
// decoded, masked body, in no coding (rulebook Part I R-A). Either way UpstreamBody is the decoded,
// masked body that every other reading of the reply takes, a WebSocket frame's included.
func TestClientFacingFromProtocolError_AnEncodedBodyGoesInItsCodingUnlessMasked(t *testing.T) {
	const plain = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node is syncing"}}`
	wire := fasthttp.AppendBrotliBytes(nil, []byte(plain))
	cf := clientFacingFromProtocolError(encodedUpstream503Err("br", wire), common.RouterErrorNodeServiceUnavailable)
	require.NotNil(t, cf)
	require.Equal(t, http.StatusServiceUnavailable, cf.UpstreamStatus)
	require.Equal(t, "application/json", cf.UpstreamContentType)
	require.Equal(t, plain, string(cf.UpstreamBody), "read decoded")
	body, coding := cf.UpstreamEncoding.Reply(cf.UpstreamBody)
	require.Equal(t, wire, body, "forwarded as the node sent it")
	require.Equal(t, "br", coding)

	const leaking = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rejected by https://node.example.com/v2/KEY123SECRET"}}`
	stacked := fasthttp.AppendBrotliBytes(nil, fasthttp.AppendGzipBytes(nil, []byte(leaking)))
	cf = clientFacingFromProtocolError(encodedUpstream503Err("gzip, br", stacked), common.RouterErrorNodeServiceUnavailable)
	require.NotNil(t, cf)
	require.NotContains(t, string(cf.UpstreamBody), "KEY123SECRET")
	require.Contains(t, string(cf.UpstreamBody), "https://node.example.com/[redacted]", "masked on the decoded body")
	require.True(t, json.Valid(cf.UpstreamBody))
	body, coding = cf.UpstreamEncoding.Reply(cf.UpstreamBody)
	require.Equal(t, cf.UpstreamBody, body, "forwarded decoded and masked")
	require.Empty(t, coding, "in no coding")
}

// MAG-6466: the node's bytes go in its coding only while the body the reply sends is, byte for byte,
// the body they decoded to. A change made after the body was decoded, before the client-facing
// verdict is built or after it (a request id put back on it, say), sends the changed body decoded, in
// no coding, so a reply never names a coding its bytes are not in.
func TestClientFacingFromProtocolError_AnEditedBodyGoesDecoded(t *testing.T) {
	const plain = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node is syncing"}}`
	const restored = `{"jsonrpc":"2.0","id":"caller-7","error":{"code":-32000,"message":"node is syncing"}}`
	wire := fasthttp.AppendBrotliBytes(nil, []byte(plain))

	// Edited on the decoded error, before the verdict is built.
	err := encodedUpstream503Err("br", wire)
	var httpErr *routersession.HTTPStatusError
	require.True(t, errors.As(err, &httpErr))
	httpErr.Body = []byte(restored)
	cf := clientFacingFromProtocolError(err, common.RouterErrorNodeServiceUnavailable)
	body, coding := cf.UpstreamEncoding.Reply(cf.UpstreamBody)
	require.Equal(t, restored, string(body), "the edited body, decoded")
	require.Empty(t, coding)

	// Edited on the verdict, in place, after it was built: the same bytes are not the same body.
	cf = clientFacingFromProtocolError(encodedUpstream503Err("br", wire), common.RouterErrorNodeServiceUnavailable)
	copy(cf.UpstreamBody[len(`{"jsonrpc":"2.0","id":`):], "2")
	body, coding = cf.UpstreamEncoding.Reply(cf.UpstreamBody)
	require.Equal(t, cf.UpstreamBody, body)
	require.Contains(t, string(body), `"id":2`)
	require.Empty(t, coding)
}

// MAG-6466: the node's Retry-After goes back as it came on the answer the reply forwards (rulebook
// Part I R-A: "Retry-After is always on that list and is forwarded as is"): a 429's, in either form,
// and any other status's.
func TestClientFacingFromProtocolError_CarriesTheRetryAfterAsItCame(t *testing.T) {
	for _, tc := range []struct {
		status     int
		retryAfter string
	}{
		{http.StatusTooManyRequests, "7"},
		{http.StatusTooManyRequests, "Wed, 21 Oct 2026 07:28:00 GMT"},
		{http.StatusServiceUnavailable, "120"},
		{http.StatusServiceUnavailable, ""},
	} {
		header := http.Header{}
		if tc.retryAfter != "" {
			header.Set("Retry-After", tc.retryAfter)
		}
		httpErr := routersession.NewHTTPStatusError(tc.status, "", header, []byte(`{"error":"slow down"}`))
		cf := clientFacingFromProtocolError(common.NewRouterErrorWrapping(common.RouterErrorNodeRateLimited, httpErr), common.RouterErrorNodeRateLimited)
		require.NotNil(t, cf)
		require.Equal(t, tc.status, cf.UpstreamStatus)
		require.Equal(t, tc.retryAfter, cf.UpstreamRetryAfter, "%d %q", tc.status, tc.retryAfter)
	}
}

// MAG-6466: a node's answer in a coding the router cannot decode cannot be masked, so it is never
// forwarded: it is no answer the router can forward, the router answers for itself as when no
// upstream answered (502), and an answer it can forward wins over it.
func TestClientFacingFromProtocolError_AnUndecodableBodyIsNotForwarded(t *testing.T) {
	undecodable := encodedUpstream503Err("compress", []byte("\x1f\x9d\x90\x7b\x00"))
	cf := clientFacingFromProtocolError(undecodable, common.RouterErrorNodeServiceUnavailable)
	require.NotNil(t, cf)
	require.Zero(t, cf.UpstreamStatus, "the node's answer is not forwarded")
	require.Empty(t, cf.UpstreamBody)
	require.Zero(t, cf.UpstreamEncoding)
	require.False(t, cf.TimedOut)
	require.Equal(t, http.StatusBadGateway, NoAnswerStatus(cf))
	require.Equal(t, common.RouterErrorNodeServiceUnavailable.Code, cf.RouterErrorCode, "the classification still travels")

	undecodableErr := RelayError{Err: undecodable, RouterError: common.RouterErrorNodeServiceUnavailable}
	_, answered := upstreamAnswerKind(undecodableErr)
	require.False(t, answered)
	throttled := upstream429RelayError("quota")
	require.Equal(t, throttled.Err, replyProtocolError(undecodableErr, []RelayError{undecodableErr, throttled}).Err,
		"a 429 the router can forward beats a 503 it cannot")
	timedOut := RelayError{Err: timeoutErr(), RouterError: common.RouterErrorContextDeadline}
	require.Equal(t, timedOut.Err, replyProtocolError(undecodableErr, []RelayError{undecodableErr, timedOut}).Err,
		"among the replies the router writes itself, a timeout is the 504")
}

// undecodable429Err is the error a sender builds for a node's 429 whose body is in a coding the router
// cannot decode, with the node's Retry-After.
func undecodable429Err() error {
	return common.NewRouterErrorWrapping(common.RouterErrorNodeRateLimited, routersession.NewHTTPStatusError(
		http.StatusTooManyRequests, "429 Too Many Requests",
		http.Header{"Content-Type": {"application/json"}, "Content-Encoding": {"compress"}, "Retry-After": {"7"}}, []byte("\x1f\x9d\x90\x7b\x00")))
}

// MAG-6466: a 429 is the node's throttle whatever its body (rulebook Part I C4), and the router never
// stamps its own status over a node's throttle (R-K; "the best-ranked 429 goes back as is, with its
// Retry-After"). One whose body the router cannot decode goes back as the node's 429 with its
// Retry-After and no body, labelled as nothing, and ranks as the throttle it is: above a timeout, a
// refused connection and an answer the router cannot forward, below an answer of a higher kind.
func TestClientFacingFromProtocolError_AnUndecodable429IsTheNodes429WithoutItsBody(t *testing.T) {
	cf := clientFacingFromProtocolError(undecodable429Err(), common.RouterErrorNodeRateLimited)
	require.NotNil(t, cf)
	require.Equal(t, http.StatusTooManyRequests, cf.UpstreamStatus)
	require.Equal(t, "429 Too Many Requests", cf.UpstreamStatusText)
	require.Equal(t, "7", cf.UpstreamRetryAfter)
	require.Empty(t, cf.UpstreamBody, "the body is dropped")
	require.Empty(t, cf.UpstreamContentType, "no body, no type")
	require.Zero(t, cf.UpstreamEncoding, "no coding")

	throttled := RelayError{Err: undecodable429Err(), RouterError: common.RouterErrorNodeRateLimited}
	kind, answered := upstreamAnswerKind(throttled)
	require.True(t, answered)
	require.Equal(t, kindThrottled, kind)
	timedOut := RelayError{Err: timeoutErr(), RouterError: common.RouterErrorContextDeadline}
	refused := RelayError{Err: refusedErr(), RouterError: common.RouterErrorConnectionRefused}
	undecodable503 := RelayError{Err: encodedUpstream503Err("compress", []byte("\x1f\x9d\x90\x7b\x00")), RouterError: common.RouterErrorNodeServiceUnavailable}
	for _, other := range []RelayError{timedOut, refused, undecodable503} {
		require.Equal(t, throttled.Err, replyProtocolError(other, []RelayError{other, throttled}).Err)
	}
	answeredFault := RelayError{Err: upstream503Err("node a down"), RouterError: common.RouterErrorNodeServiceUnavailable}
	require.Equal(t, answeredFault.Err, replyProtocolError(throttled, []RelayError{throttled, answeredFault}).Err,
		"a fault beats a throttle, as for any 429")
}

// End to end through the processor: a 503 the router cannot decode next to a 429 it can forward is
// the 429, whichever arrives first, and alone it is the router's 502.
func TestProcessingResult_AnUndecodableAnswerIsNotForwarded(t *testing.T) {
	undecodable := func() error { return encodedUpstream503Err("compress", []byte("\x1f\x9d\x90\x7b\x00")) }
	for _, undecodableFirst := range []bool{true, false} {
		undecodableDelay, throttleDelay := time.Millisecond, 2*time.Millisecond
		if !undecodableFirst {
			undecodableDelay, throttleDelay = throttleDelay, undecodableDelay
		}
		rp, _, closer := newTwoProviderProcessor(t)
		go SendProtocolError(rp, "provider@a", undecodableDelay, undecodable())
		go SendProtocolError(rp, "provider@b", throttleDelay, upstream429RelayError("quota").Err)
		waitForBoth(t, rp)
		result, err := rp.ProcessingResult()
		closer()
		require.Error(t, err)
		require.Equal(t, http.StatusTooManyRequests, result.StatusCode, "undecodable first: %v", undecodableFirst)
		require.Equal(t, "quota", string(result.GetClientFacing().UpstreamBody))
	}

	// Two 503s the router cannot decode are not forwarded either: no answer can be forwarded, and the
	// router answers as when none answered.
	rp, _, closer := newTwoProviderProcessor(t)
	go SendProtocolError(rp, "provider@a", time.Millisecond, undecodable())
	go SendProtocolError(rp, "provider@b", 2*time.Millisecond, undecodable())
	waitForBoth(t, rp)
	result, err := rp.ProcessingResult()
	closer()
	require.Error(t, err)
	require.Equal(t, http.StatusBadGateway, result.StatusCode)
	require.Zero(t, result.GetClientFacing().UpstreamStatus)
}

// End to end through the processor: 429s the router cannot decode go back as the node's 429 with its
// Retry-After and no body, and so does one next to a 503 the router cannot decode or a timeout,
// whichever arrives first.
func TestProcessingResult_AnUndecodable429IsTheNodes429(t *testing.T) {
	for name, other := range map[string]func() error{
		"another undecodable 429": undecodable429Err,
		"an undecodable 503":      func() error { return encodedUpstream503Err("compress", []byte("\x1f\x9d\x90\x7b\x00")) },
		"a timeout":               timeoutErr,
	} {
		for _, throttleFirst := range []bool{true, false} {
			throttleDelay, otherDelay := time.Millisecond, 2*time.Millisecond
			if !throttleFirst {
				throttleDelay, otherDelay = otherDelay, throttleDelay
			}
			rp, _, closer := newTwoProviderProcessor(t)
			go SendProtocolError(rp, "provider@a", throttleDelay, undecodable429Err())
			go SendProtocolError(rp, "provider@b", otherDelay, other())
			waitForBoth(t, rp)
			result, err := rp.ProcessingResult()
			closer()
			require.Error(t, err)
			require.Equal(t, http.StatusTooManyRequests, result.StatusCode, "%s, 429 first: %v", name, throttleFirst)
			cf := result.GetClientFacing()
			require.Equal(t, http.StatusTooManyRequests, cf.UpstreamStatus, name)
			require.Equal(t, "7", cf.UpstreamRetryAfter, name)
			require.Empty(t, cf.UpstreamBody, name)
		}
	}
}
