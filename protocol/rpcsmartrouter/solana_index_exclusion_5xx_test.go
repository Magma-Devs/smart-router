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

// TestSolanaMinus32010InsideA5xx_ThePeerIsAsked_MAG5248: Solana's -32010 (a node that excludes the
// key from its account secondary indexes) inside a 5xx keeps main's reading until its ruling
// (common.ChainRowPendingInsideA5xx): the status decides the retry, so the peer is asked and its answer
// served. Under a 2xx the row decides, as on main: the read ends with the node's reply.
func TestSolanaMinus32010InsideA5xx_ThePeerIsAsked_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "SOLANA", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	request := []byte(`{"jsonrpc":"2.0","method":"getTokenAccountsByOwner","params":["4Nd1mBQtrMJVYVfKf2PJy9NZUZdTAsp7D4xWLs4gDB4T",{"programId":"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"}],"id":1}`)
	const excluded = `{"jsonrpc":"2.0","id":1,"error":{"code":-32010,"message":"excluded from account secondary indexes; this RPC method unavailable for key"}}`
	peer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":1},"value":[]}}`}

	for _, tc := range []struct {
		name      string
		status    int
		peerAsked bool
	}{
		{"inside a 503: the peer is asked, as on main", http.StatusServiceUnavailable, true},
		{"inside a 500: the peer is asked, as on main", http.StatusInternalServerError, true},
		{"control, under a 200: the row ends the read, as on main", http.StatusOK, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits, server, _ := newRefusalTestServerForChain(t, "SOLANA", chainParser, logs, refusalReply{tc.status, excluded}, peer)
			for i := 0; i < 3; i++ {
				before := loadRefusalHits(hits)
				result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
				after := loadRefusalHits(hits)
				if !tc.peerAsked {
					require.Equal(t, [2]int64{1, 0}, [2]int64{after[0] - before[0], after[1] - before[1]}, "the row ends the read on the first provider")
					require.NoError(t, sendErr)
					require.NotNil(t, result)
					require.NotNil(t, result.Reply)
					require.Contains(t, string(result.Reply.Data), "-32010", "the caller gets the node's reply")
					continue
				}
				require.Equal(t, [2]int64{1, 1}, [2]int64{after[0] - before[0], after[1] - before[1]}, "the 5xx fails over to the peer")
				require.NoError(t, sendErr)
				require.NotNil(t, result)
				require.NotNil(t, result.Reply)
				require.JSONEq(t, peer.body, string(result.Reply.Data), "the caller gets the peer's answer")
			}
		})
	}
}
