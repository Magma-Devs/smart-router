package chainlib

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

// headReadRateLimitBodies are the replies measured in review, each inside an HTTP 200: Ankr's
// -32090 "Too many requests" and two -32000 bodies in a node's words. The generic wording rows read
// all three as rate limits until they go with MAG-5248 items 2 and 3 (MAG-5487); the router's own
// head and block-hash reads keep reading the words then (common.RateLimitWording): a hold-off
// recorded by mistake costs a poll, while a rate refusal missed refuses the url at verification
// and fails every poll of its tracker (MAG-4165).
var headReadRateLimitBodies = []string{
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32090,"message":"Too many requests"}}`,
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Too many requests"}}`,
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rate limit exceeded"}}`,
}

func TestChainFetcher_HeadReadsTypeRateLimitWording(t *testing.T) {
	for _, body := range headReadRateLimitBodies {
		cf := newEthChainFetcherWithReply(t, body)

		_, err := cf.FetchLatestBlockNum(context.Background())
		require.ErrorIs(t, err, common.StatusCodeError429, body)
		require.True(t, IsRateLimitFailure(err), body)

		_, err = cf.FetchBlockHashByNum(context.Background(), 100)
		require.ErrorIs(t, err, common.StatusCodeError429, body)
		require.True(t, IsRateLimitFailure(err), body)
	}
}

// The wording decides only an error no specific row named: no verdict, an unknown one, or -32000's
// catch-all. A revert whose reason says "rate limit" stays the revert, and a code with a row of its
// own keeps that row's reading.
func TestRateLimitedErrorBody_WordingDecidesOnlyAnUnnamedError(t *testing.T) {
	for _, tc := range []struct {
		chainID string
		code    int
		message string
		want    bool
	}{
		{"ETH1", -32000, "Too many requests", true},
		{"ETH1", -32000, "rate limit exceeded", true},
		{"ETH1", 0, "Rate limit reached for requests", true},
		{"ETH1", -32090, "Too many requests", true},
		{"ETH1", 429, "Too Many Requests", true},
		{"SOLANA", -32000, "Too many requests", true},
		{"ETH1", -32000, "nonce too low", false},
		{"ETH1", 3, "execution reverted: rate limit", false},
		{"ETH1", -32603, "Too Many Requests", false},
		{"SOLANA", -32005, "Node is behind by 42 slots", false},
	} {
		err := RateLimitedErrorBody(tc.chainID, tc.code, tc.message)
		require.Equal(t, tc.want, err != nil, "%s, code %d, %q", tc.chainID, tc.code, tc.message)
		if tc.want {
			require.ErrorIs(t, err, common.StatusCodeError429)
		}
	}
}

// headRateLimitingRouter answers the head probe inside an HTTP 200 with body and every other request
// with 0x1, and counts the head probes it is sent.
type headRateLimitingRouter struct {
	body  string
	heads atomic.Int32
}

func (r *headRateLimitingRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	data := `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
	if chainMessage.GetApi().Name == "eth_blockNumber" {
		r.heads.Add(1)
		data = r.body
	}
	return &RelayReplyWrapper{StatusCode: http.StatusOK, RelayReply: &pairingtypes.RelayReply{Data: []byte(data)}}, common.NodeUrl{}, "", nil
}

func (r *headRateLimitingRouter) ExtensionsSupported(internalPath string, extensions []string) bool {
	return true
}

// A url whose head read is refused for rate is throttled at verification, not refused, and its head
// is asked once: the rate limit ends the read's retries. Read as a plain failure, the url was
// refused, and re-verification counted it toward demotion.
func TestValidateReport_HeadReadRateLimitWordingThrottlesTheURL(t *testing.T) {
	for _, body := range headReadRateLimitBodies {
		router := &headRateLimitingRouter{body: body}
		cf := newEthChainFetcherWithRouterErr(t, nil)
		cf.chainRouter = router
		cf.endpoint.NodeUrls = []common.NodeUrl{{Url: "http://127.0.0.1:1"}}

		results, admissionErr := cf.ValidateReport(context.Background())
		require.True(t, IsRateLimitFailure(admissionErr), "%s: the pass decided nothing, it refused nothing: %v", body, admissionErr)
		require.Len(t, results, 1)
		require.False(t, results[0].Refused, body)
		require.NotEmpty(t, results[0].Throttled, body)
		require.Equal(t, int32(1), router.heads.Load(), "%s: a rate limit ends the head read's retries", body)
	}
}
