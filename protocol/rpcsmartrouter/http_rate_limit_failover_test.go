package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

func TestHTTP429JSONRPCBodyReachesBackup(t *testing.T) {
	rand.InitRandomSeed()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	require.NoError(t, err)
	defer closeServer()

	for _, code := range []int{-32005, -32601, -32602} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":%d,"message":"You've exceeded the RPS limit available on the current plan"}}`, code)
			hits, server := newRefusalTestServer(t, parser, logs, refusalReply{http.StatusTooManyRequests, body}, refusalReply{http.StatusOK, refusalPeerAnswer})
			result, sendErr := sendRefusalTestRequest(t, context.Background(), parser, server)
			require.NoError(t, sendErr)
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits), "one refused primary request and one successful backup request")
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data))
			require.Equal(t, "1", refusalReplyHeader(result, common.RETRY_COUNT_HEADER_NAME))
		})
	}
}
