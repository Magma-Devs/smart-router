package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// TestSolanaMinus32010_ThePeerIsAsked_MAG6298: Solana's -32010 is one node's setting, a key its
// operator left out of the account secondary indexes, so a provider that indexes the key is asked,
// under a 2xx as inside a 5xx, and its answer is served. When every provider leaves the key out, the
// caller gets the node's own -32010.
func TestSolanaMinus32010_ThePeerIsAsked_MAG6298(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "SOLANA", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	const (
		listed   = `{"jsonrpc":"2.0","method":"getTokenAccountsByOwner","params":["4Nd1mBQtrMJVYVfKf2PJy9NZUZdTAsp7D4xWLs4gDB4T",{"programId":"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"}],"id":1}`
		unlisted = `{"jsonrpc":"2.0","method":"getAccountsByAKeyTheSpecDoesNotList","params":["TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"],"id":1}`
		excluded = `{"jsonrpc":"2.0","id":1,"error":{"code":-32010,"message":"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA excluded from account secondary indexes; this RPC method unavailable for key"}}`
	)
	peer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":1},"value":[]}}`}

	for _, tc := range []struct {
		name, request string
		status        int
	}{
		{"under a 200", listed, http.StatusOK},
		{"under a 200, a method the spec does not list", unlisted, http.StatusOK},
		{"inside a 500", listed, http.StatusInternalServerError},
		{"inside a 503", listed, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits, server, _ := newRefusalTestServerForChain(t, "SOLANA", chainParser, logs, refusalReply{tc.status, excluded}, peer)
			for i := 0; i < 3; i++ {
				before := loadRefusalHits(hits)
				result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(tc.request))
				after := loadRefusalHits(hits)
				require.Equal(t, [2]int64{1, 1}, [2]int64{after[0] - before[0], after[1] - before[1]}, "the peer is asked")
				require.NoError(t, sendErr)
				require.NotNil(t, result)
				require.NotNil(t, result.Reply)
				require.JSONEq(t, peer.body, string(result.Reply.Data), "the caller gets the peer's answer")
			}
		})
	}

	t.Run("every provider leaves the key out: the caller gets the node's reply", func(t *testing.T) {
		hits, server, _ := newRefusalTestServerForChain(t, "SOLANA", chainParser, logs, refusalReply{http.StatusOK, excluded}, refusalReply{http.StatusOK, excluded})
		result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(listed))
		asked := loadRefusalHits(hits)
		require.Equal(t, [2]int64{1, 1}, [2]int64{asked[0], asked[1]}, "each provider is asked once")
		require.NoError(t, sendErr)
		require.NotNil(t, result)
		require.NotNil(t, result.Reply)
		require.JSONEq(t, excluded, string(result.Reply.Data))
	})
}
