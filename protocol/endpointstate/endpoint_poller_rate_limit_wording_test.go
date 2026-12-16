package endpointstate

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// pollRateLimitBodies are the replies measured in review, each inside an HTTP 200: Ankr's -32090
// "Too many requests" and two -32000 bodies in a node's words. The generic wording rows read all
// three as rate limits until they go with MAG-5248 items 2 and 3 (MAG-5487); the poller behind
// every per-url ChainTracker keeps reading the words then, as the chain fetcher does
// (common.RateLimitWording): a missed rate refusal fails every poll and keeps the start loop
// retrying into the limit (MAG-4165).
var pollRateLimitBodies = []string{
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32090,"message":"Too many requests"}}`,
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Too many requests"}}`,
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rate limit exceeded"}}`,
}

func TestEndpointPoller_HeadReadsTypeRateLimitWording(t *testing.T) {
	for _, body := range pollRateLimitBodies {
		poller := newReplyingETHPoller(t, body)

		_, err := poller.FetchLatestBlockNum(context.Background())
		require.ErrorIs(t, err, common.StatusCodeError429, body)
		require.True(t, chainlib.IsRateLimitFailure(err), body)

		_, err = poller.FetchBlockHashByNum(context.Background(), 100)
		require.ErrorIs(t, err, common.StatusCodeError429, body)
		require.True(t, chainlib.IsRateLimitFailure(err), body)
	}
}

// The SVM tracker's latest-slot poll reads the raw reply itself (CustomMessage), and takes the same
// wording.
func TestEndpointPoller_CustomMessage_TypesRateLimitWording(t *testing.T) {
	const url = "ws://sol-ep:8900"
	poller := NewEndpointPoller(
		&routersession.Endpoint{NetworkAddress: url, Enabled: true},
		&fixedReplyConnection{url: url, body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Too many requests"}}`},
		nil,
		"SOLANA",
		spectypes.APIInterfaceJsonRPC,
	)
	request := []byte(`{"jsonrpc":"2.0","id":1,"method":"getLatestBlockhash","params":[]}`)

	_, err := poller.CustomMessage(context.Background(), "", request, "POST", "getLatestBlockhash")
	require.ErrorIs(t, err, common.StatusCodeError429)
}

// End to end through a per-url ChainTracker: each body lands in the hold-off registry under the url,
// and ends the start's first-fetch burst with the typed 429 instead of retrying into the limit.
func TestChainTracker_RateLimitWordingRecordsAHoldoff(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const url = "ws://eth-ep:8546"
	for _, body := range pollRateLimitBodies {
		connection := &countingReplyConnection{fixedReplyConnection: fixedReplyConnection{url: url, body: body}}
		poller := NewEndpointPoller(
			&routersession.Endpoint{NetworkAddress: url, Enabled: true},
			connection,
			newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC),
			"ETH1",
			spectypes.APIInterfaceJsonRPC,
		)
		registry := holdoff.NewRegistryWithClock(time.Now)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		tracker, err := chaintracker.NewChainTracker(ctx, poller, chaintracker.ChainTrackerConfig{
			BlocksToSave:          1,
			AverageBlockTime:      222 * time.Millisecond,
			ServerBlockMemory:     100,
			ChainId:               "ETH1",
			ParseDirectiveEnabled: true,
			FlatPollInterval:      10 * time.Millisecond,
			RateLimitHoldoff:      registry,
			RateLimitURL:          url,
		})
		require.NoError(t, err)

		err = tracker.StartAndServe(ctx)
		cancel()
		require.ErrorIs(t, err, common.StatusCodeError429, "%s: the start must end on the typed rate limit, not a parse failure", body)
		require.True(t, registry.HeldOff(url, url), "%s: the refusal must hold the url off in the registry", body)
		require.Equal(t, int32(1), connection.calls.Load(), "%s: the first-fetch burst must not retry into the limit", body)
	}
}
