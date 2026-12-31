package chainlib

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"

	"github.com/magma-Devs/smart-router/internal/testutil"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// MAG-5866: a server that asks the router to slow down at the HTTP/2 layer, with a stream reset or a
// GOAWAY carrying ENHANCE_YOUR_CALM, cuts the router's own head read off with an error Go's HTTP/2
// stack words, and no status carries it. It is a rate limit on the head read, as on a client relay
// (MAG-5487): verification throttles the url and keeps its last verdict instead of refusing it, and
// the read stops its zero-delay retries. A typed 429 already did both.

// headReadSlowDowns are the three frames a server can answer the head read's headers with.
var headReadSlowDowns = []struct {
	name   string
	answer func(framer *http2.Framer)
}{
	{"stream reset", func(framer *http2.Framer) { _ = framer.WriteRSTStream(1, http2.ErrCodeEnhanceYourCalm) }},
	{"GOAWAY with the stream received", func(framer *http2.Framer) { _ = framer.WriteGoAway(1, http2.ErrCodeEnhanceYourCalm, nil) }},
	{"GOAWAY with the stream never received", func(framer *http2.Framer) { _ = framer.WriteGoAway(0, http2.ErrCodeEnhanceYourCalm, nil) }},
}

// headFailingRouter fails the head probe with err, as the chain router hands a sender's transport
// error back (named by the url's fingerprint), answers every other request with 0x1, and counts the
// head probes it is sent.
type headFailingRouter struct {
	err   error
	heads atomic.Int32
}

func (r *headFailingRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	if chainMessage.GetApi().Name == "eth_blockNumber" {
		r.heads.Add(1)
		return nil, common.NodeUrl{}, "", metrics.NodeError(r.err, "", "http://127.0.0.1:1")
	}
	return &RelayReplyWrapper{StatusCode: http.StatusOK, RelayReply: &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)}}, common.NodeUrl{}, "", nil
}

func (r *headFailingRouter) ExtensionsSupported(internalPath string, extensions []string) bool {
	return true
}

func validateWithHeadError(t *testing.T, headErr error) (results []NodeURLValidation, heads int32, admissionErr error) {
	t.Helper()
	router := &headFailingRouter{err: headErr}
	cf := newEthChainFetcherWithRouterErr(t, nil)
	cf.chainRouter = router
	cf.endpoint.NodeUrls = []common.NodeUrl{{Url: "http://127.0.0.1:1"}}
	results, admissionErr = cf.ValidateReport(context.Background())
	return results, router.heads.Load(), admissionErr
}

func TestValidateReport_HeadReadHTTP2SlowDownThrottlesTheURL_MAG5866(t *testing.T) {
	for _, slowDown := range headReadSlowDowns {
		t.Run(slowDown.name, func(t *testing.T) {
			headErr := testutil.RealHTTP2SlowDown(t, slowDown.answer)
			require.True(t, IsRateLimitFailure(headErr), "a server asking the router to slow down is a rate limit: %v", headErr)

			results, heads, admissionErr := validateWithHeadError(t, headErr)
			require.True(t, IsRateLimitFailure(admissionErr), "the pass decided nothing, it refused nothing: %v", admissionErr)
			require.Len(t, results, 1)
			require.False(t, results[0].Refused, "throttled, not refused")
			require.NotEmpty(t, results[0].Throttled)
			require.Equal(t, int32(1), heads, "a rate limit ends the head read's zero-delay retries")
		})
	}

	// Any other GOAWAY is a connection reset, as before, not a rate limit: the read keeps its
	// retries for a node that is still booting. A reset decided nothing about the node (Q156), so
	// the checks measured from the head hold the url, as a route's last url, rather than refuse it
	// (MAG-6424).
	t.Run("a GOAWAY without ENHANCE_YOUR_CALM is no rate limit", func(t *testing.T) {
		headErr := testutil.RealHTTP2SlowDown(t, func(framer *http2.Framer) { _ = framer.WriteGoAway(1, http2.ErrCodeNo, nil) })
		require.False(t, IsRateLimitFailure(headErr), "%v", headErr)

		results, heads, admissionErr := validateWithHeadError(t, headErr)
		require.NoError(t, admissionErr, "the url is held, not refused")
		require.Len(t, results, 1)
		require.False(t, results[0].Refused)
		require.Empty(t, results[0].Throttled, "no rate limit")
		require.NotEmpty(t, results[0].Undecided, "held until the checks pass: they decided nothing")
		require.Greater(t, heads, int32(1), "a plain failure keeps the read's retries")
	})
}
