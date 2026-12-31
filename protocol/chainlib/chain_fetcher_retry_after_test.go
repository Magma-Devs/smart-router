package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/stretchr/testify/require"
)

// erringChainRouter fails every SendNodeMsg with a fixed error, standing in for the
// chain proxy layer so the tests below exercise only ChainFetcher's wrapping.
type erringChainRouter struct{ err error }

func (r erringChainRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	return nil, common.NodeUrl{}, "", r.err
}

func (r erringChainRouter) ExtensionsSupported(internalPath string, extensions []string) bool {
	return true
}

func newEthChainFetcherWithRouterErr(t *testing.T, routerErr error) *ChainFetcher {
	t.Helper()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "ETH1")
	require.NoError(t, err)
	cp, err := NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	cp.SetSpec(spec)
	return &ChainFetcher{
		endpoint:    &routersession.RPCProviderEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC},
		chainRouter: erringChainRouter{err: routerErr},
		chainParser: cp,
	}
}

// rateLimited429 builds the error shape the HTTP-family proxies produce for an upstream
// 429: HandleStatusError's sentinel enriched by WithRetryAfter, wrapped once by the
// proxy's FormatWarning.
func rateLimited429(retryAfterSeconds string) error {
	h := http.Header{}
	if retryAfterSeconds != "" {
		h.Set("Retry-After", retryAfterSeconds)
	}
	return utils.FormatWarning("Received invalid status code", common.WithRetryAfter(common.StatusCodeError429, h, time.Now()))
}

// The latest-block fetch used to pass the send error as a FormatDebug attribute,
// which returns a plain fmt.Errorf with no Unwrap — severing errors.Is and RetryAfterFrom
// for every consumer (startup verification, epoch re-verification, the ChainTracker).
func TestChainFetcher_FetchLatestBlockNum_PreservesRateLimitCause(t *testing.T) {
	cf := newEthChainFetcherWithRouterErr(t, rateLimited429("120"))

	_, err := cf.FetchLatestBlockNum(context.Background())
	require.Error(t, err)
	require.ErrorIs(t, err, common.StatusCodeError429)
	d, ok := common.RetryAfterFrom(err)
	require.True(t, ok, "Retry-After must survive the fetcher's wrapping")
	require.Equal(t, 2*time.Minute, d)
}

// Same sever existed on the block-hash path (fork detection, tracker init).
func TestChainFetcher_FetchBlockHashByNum_PreservesRateLimitCause(t *testing.T) {
	cf := newEthChainFetcherWithRouterErr(t, rateLimited429("30"))

	_, err := cf.FetchBlockHashByNum(context.Background(), 1)
	require.Error(t, err)
	require.ErrorIs(t, err, common.StatusCodeError429)
	d, ok := common.RetryAfterFrom(err)
	require.True(t, ok)
	require.Equal(t, 30*time.Second, d)
}

// A plain transport failure must not read as a rate limit through the same wrapping.
func TestChainFetcher_FetchLatestBlockNum_PlainErrorIsNotRateLimit(t *testing.T) {
	cf := newEthChainFetcherWithRouterErr(t, errors.New("dial tcp 1.2.3.4:443: connect: connection refused"))

	_, err := cf.FetchLatestBlockNum(context.Background())
	require.Error(t, err)
	require.NotErrorIs(t, err, common.StatusCodeError429)
	_, ok := common.RetryAfterFrom(err)
	require.False(t, ok)
}

// The health report used to carry on past a failed head probe and verify every latest-distance
// check against NOT_APPLICABLE (2^64-1 once cast), reporting the url green to `smartrouter health`.
// A failed head read is now the row's latestBlockError, each check that needs the head is failed as
// "latest block unavailable" without being run, and the rest still run (MAG-4278). A node that is
// down decided nothing about its chain (Q156): the url is held out of rotation, as a route's last
// url, until its checks pass, not refused (MAG-6424).
func TestValidateReport_FailedHeadReadHoldsTheURL(t *testing.T) {
	cf := newEthChainFetcherWithRouterErr(t, errors.New("node down"))
	cf.endpoint.NodeUrls = []common.NodeUrl{{Url: "http://127.0.0.1:1"}}
	verifications, err := cf.chainParser.GetVerifications(nil, "", cf.endpoint.ApiInterface)
	require.NoError(t, err)

	results, admissionErr := cf.ValidateReport(context.Background())
	require.NoError(t, admissionErr, "every check decided nothing: the url is held, not refused")
	require.Len(t, results, 1)
	row := results[0]
	require.False(t, row.Refused)
	require.NotEmpty(t, row.Undecided, "held until its checks pass: they decided nothing")
	require.Equal(t, spectypes.NOT_APPLICABLE, row.LatestBlock)
	require.Contains(t, row.LatestBlockError, "node down")
	require.Len(t, row.Verifications, len(verifications), "one row per verification")

	headDependent, headFree := 0, 0
	for i, verification := range verifications {
		got := row.Verifications[i]
		require.Equal(t, verification.Name, got.Name)
		require.False(t, got.Ok, "every relay fails, so no verification passes: %s", got.Name)
		if verificationNeedsHead(verification) {
			headDependent++
			require.Contains(t, got.Error, "latest block unavailable", got.Name)
			require.Contains(t, got.Error, "node down", "the head error is carried: %s", got.Name)
		} else {
			headFree++
			require.NotContains(t, got.Error, "latest block unavailable", "a check that needs no head is run: %s", got.Name)
		}
	}
	require.Positive(t, headDependent, "ETH1 has a latest-distance check, or this test proves nothing")
	require.Positive(t, headFree, "ETH1 has a check that needs no head, or this test proves nothing")
}

// headOnlyRefusingRouter answers every relay except the head probe, the way a node behind a proxy
// that refuses or rate-limits eth_blockNumber does, and counts the methods it is sent.
type headOnlyRefusingRouter struct {
	mu   sync.Mutex
	sent map[string]int
}

func (r *headOnlyRefusingRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	method := chainMessage.GetApi().Name
	r.mu.Lock()
	r.sent[method]++
	r.mu.Unlock()
	if method == "eth_blockNumber" {
		return nil, common.NodeUrl{}, "", errors.New("head probe refused")
	}
	return &RelayReplyWrapper{StatusCode: http.StatusOK, RelayReply: &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)}}, common.NodeUrl{}, "", nil
}

func (r *headOnlyRefusingRouter) ExtensionsSupported(internalPath string, extensions []string) bool {
	return true
}

// A node that answers everything but the head probe keeps the checks it passes in the health
// report: chain-id needs no head and is reported ok, the latest-distance check (pruning) is failed
// as "latest block unavailable" without being sent, and the url still does not pass (MAG-4278). A
// head read that got no answer decided nothing (Q156), so pruning holds the url as a route's last
// url instead of refusing it (MAG-6424).
func TestValidateReport_HeadFailureStillReportsHeadIndependentChecks(t *testing.T) {
	router := &headOnlyRefusingRouter{sent: map[string]int{}}
	cf := newEthChainFetcherWithRouterErr(t, nil)
	cf.chainRouter = router
	cf.endpoint.NodeUrls = []common.NodeUrl{{Url: "http://127.0.0.1:1"}}

	results, admissionErr := cf.ValidateReport(context.Background())
	require.NoError(t, admissionErr, "a base check that decided nothing holds the provider's only url")
	require.Len(t, results, 1)
	row := results[0]
	require.Equal(t, spectypes.NOT_APPLICABLE, row.LatestBlock, "no head was measured")
	require.Contains(t, row.LatestBlockError, "head probe refused")
	require.False(t, row.Refused)
	require.Contains(t, row.Undecided, "pruning", "held until pruning passes: it decided nothing")

	byName := map[string]VerificationResult{}
	allOk := true
	for _, v := range row.Verifications {
		byName[v.Name] = v
		allOk = allOk && v.Ok
	}
	require.False(t, allOk, "a url whose head probe failed does not pass")

	chainID, reported := byName["chain-id"]
	require.True(t, reported, "chain-id needs no head; it must still be reported")
	require.True(t, chainID.Ok, chainID.Error)

	pruning, reported := byName["pruning"]
	require.True(t, reported, "a check that needs the head is reported failed, not dropped")
	require.False(t, pruning.Ok)
	require.Contains(t, pruning.Error, "latest block unavailable")
	require.Contains(t, pruning.Error, "head probe refused", "the head error says why")

	router.mu.Lock()
	defer router.mu.Unlock()
	require.Positive(t, router.sent["eth_chainId"], "the head-independent check was sent")
	require.Zero(t, router.sent["eth_getBlockByNumber"], "the latest-distance check is not sent against an unknown head")
}

// movingHeadRouter answers every relay with 0x1, except the head probe: each eth_blockNumber
// answers a block higher than the last, like a chain that moved between two reads.
type movingHeadRouter struct {
	mu   sync.Mutex
	head int
	sent map[string]int
}

func (r *movingHeadRouter) SendNodeMsg(ctx context.Context, chainMessage ChainMessageForSend, extensions []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	method := chainMessage.GetApi().Name
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent[method]++
	result := "0x1"
	if method == "eth_blockNumber" {
		r.head++
		result = fmt.Sprintf("0x%x", 0x1400000+r.head)
	}
	return &RelayReplyWrapper{StatusCode: http.StatusOK, RelayReply: &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"` + result + `"}`)}}, common.NodeUrl{}, "", nil
}

// Urls that share a connection are asked each check once. Each add-on set reads its own head, so
// the head can differ between them; a check not measured from the head is still one ask (MAG-4231).
func TestValidateReport_AHeadFreeCheckIsAskedOnceAsTheHeadMoves(t *testing.T) {
	router := &movingHeadRouter{sent: map[string]int{}}
	cf := newEthChainFetcherWithRouterErr(t, nil)
	cf.chainRouter = router
	cf.endpoint.NodeUrls = []common.NodeUrl{
		{Url: "http://127.0.0.1:1"},
		{Url: "http://127.0.0.1:1", Addons: []string{"trace"}},
		{Url: "http://127.0.0.1:1", Addons: []string{"debug"}},
	}

	_, _ = cf.ValidateReport(context.Background())
	router.mu.Lock()
	defer router.mu.Unlock()
	require.Greater(t, router.sent["eth_blockNumber"], 1, "each add-on set reads its own head, or this test proves nothing")
	require.Equal(t, 1, router.sent["eth_chainId"], "chain-id is not measured from the head: one ask for the shared connection")
}
