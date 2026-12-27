package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// The side by side (PRD §7 Step 1; MAG-5606) counts a node's JSON-RPC error under a 5xx as it counts
// the same error under a 200, through the whole relay with two providers. The JSON-RPC sender's spec
// rows act on that 5xx's retry verdict (classifyDirectRPCErrorWithSpecRows), and bitcoind answers a
// JSON-RPC 1.0 request's errors under a 500, so the read and write windows (MAG-5609) must see it. At
// shadow the relay is the same either way: the read fails over to the peer.
func TestSideBySideCountsANodeErrorUnderA5xxAsUnderA200(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "BTC", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	// A Bitcoin chain whose bundled spec row reads -8 as the caller's, where the family table reads it
	// as a parameter this node can't serve: a mismatch the windows must count.
	const chainID = "MAG5606SIDE5XX"
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID, Imports: []string{"BTC"}}, "BTC": {Index: "BTC"}})
	row := &spectypes.ErrorRow{
		ID: "bitcoin.invalid_parameter", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage(`-8`), Error: "USER_INVALID_PARAMS", Source: "s",
	}
	policy := common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{row}}, true)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy(chainID, policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	previous := common.CurrentSpecRowsStage()
	common.SetSpecRowsStage(common.SpecRowsStageShadow)
	t.Cleanup(func() { common.SetSpecRowsStage(previous) })

	var mu sync.Mutex
	var seen []common.SpecRowsComparison
	common.SetSpecRowsCallback(func(comparison common.SpecRowsComparison) {
		if comparison.ChainID != chainID {
			return // another test's relay, still in flight
		}
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, comparison)
	})
	t.Cleanup(func() { common.SetSpecRowsCallback(nil) })

	refusal := `{"result":null,"error":{"code":-8,"message":"Invalid parameter, unknown verbosity"},"id":1}`
	peer := refusalReply{http.StatusOK, `{"result":"0000000000000000000000000000000000000000000000000000000000000001","error":null,"id":1}`}
	request := []byte(`{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[1]}`)
	for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
		mu.Lock()
		seen = nil
		mu.Unlock()
		hits, server, _ := newRefusalTestServerForChain(t, chainID, chainParser, logs, refusalReply{status, refusal}, peer)
		result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
		require.NoError(t, sendErr, "HTTP %d", status)
		require.Contains(t, string(result.GetReply().GetData()), "0000000000000000000000000000000000000000000000000000000000000001", "HTTP %d: the peer answers", status)
		require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits), "HTTP %d: at shadow the read fails over, as on main", status)

		mu.Lock()
		got := append([]common.SpecRowsComparison(nil), seen...)
		mu.Unlock()
		require.Len(t, got, 1, "HTTP %d: the node's error is compared once", status)
		require.Equal(t, common.SpecRowsDiffer, got[0].Kind, "HTTP %d", status)
		require.Equal(t, "bitcoin.invalid_parameter", got[0].Row.ID, "HTTP %d", status)
		require.Equal(t, "USER_INVALID_PARAMS", got[0].SpecError, "HTTP %d", status)
		require.Equal(t, "CHAIN_BITCOIN_INVALID_PARAMETER", got[0].CodeError, "HTTP %d", status)
		require.Equal(t, common.SpecRowsScopeRead, got[0].Scope, "HTTP %d", status)
		require.Equal(t, chainID, got[0].ChainID, "HTTP %d", status)
	}
}
