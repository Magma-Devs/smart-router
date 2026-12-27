package rpcsmartrouter

import (
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A broadcast the spec does not list (a POST to Cosmos SDK's broadcast path on a chain whose spec
// leaves it out) is neither a write nor a read: the REST sender and the results manager both read
// its reply by the rows, and both read a read's in the chapter's order (MAG-5254). Before, the
// results manager put the read's status rule on the broadcast while its sender did not.
func TestRESTRead_ABroadcastIsNoRead_SenderAndResultsManagerAgree_MAG5254(t *testing.T) {
	rand.InitRandomSeed()
	// A Cosmos row reads this under any status, so the rows and the read's status rule disagree on a 403.
	const refusal = `{"message":"account sequence mismatch, expected 5, got 4: incorrect account sequence"}`
	parser := cosmosHubWithoutBroadcastParser(t)

	broadcast, err := parser.ParseMsg("/cosmos/tx/v1beta1/txs", []byte(`{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	read, err := parser.ParseMsg("/cosmos/base/tendermint/v1beta1/blocks/17", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.False(t, specRowsRequestOf("COSMOSHUB", spectypes.APIInterfaceRest, broadcast).ctx.RESTRead, "the sender: a broadcast is no read")
	require.True(t, specRowsRequestOf("COSMOSHUB", spectypes.APIInterfaceRest, read).ctx.RESTRead, "the sender: a read")

	var (
		mu    sync.Mutex
		named []string
	)
	common.SetErrorMetricsCallback(func(_ uint32, errorName, _ string, _ bool, chainID, _ string, _ common.ErrorSource) {
		if chainID == "COSMOSHUB" {
			mu.Lock()
			named = append(named, errorName)
			mu.Unlock()
		}
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })
	recorded := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(named)
	}

	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, parser,
		relayEndNode{name: "refuses", handler: relayEndReply(http.StatusForbidden, refusal, 0)})

	result := sendCosmosREST(t, server, 5_254_001, http.MethodPost, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`)
	require.Equal(t, http.StatusForbidden, result.StatusCode)
	require.Contains(t, recorded(), common.RouterErrorChainInvalidSequence.Name, "the results manager reads a broadcast's 403 by the rows, as its sender does")
	require.NotContains(t, recorded(), common.RouterErrorNodeAccessDenied.Name)

	mu.Lock()
	named = nil
	mu.Unlock()
	result = sendCosmosREST(t, server, 5_254_002, http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/17", "")
	require.Equal(t, http.StatusForbidden, result.StatusCode)
	require.Contains(t, recorded(), common.RouterErrorNodeAccessDenied.Name, "a read's 403 refuses the router, whatever its body")
	require.NotContains(t, recorded(), common.RouterErrorChainInvalidSequence.Name)
}
