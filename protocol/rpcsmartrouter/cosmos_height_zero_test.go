package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

const cosmosHeightHeader = "x-cosmos-block-height"

// A Cosmos node answers a height of 0 from its latest block, so the router reads the request as one
// with no height (MAG-6712), on REST and on gRPC. Any other height is the block the request names.
func TestCosmosHeightZeroIsReadAsNoHeight(t *testing.T) {
	for _, iface := range []struct{ name, url, method string }{
		{spectypes.APIInterfaceRest, "/cosmos/bank/v1beta1/balances/cosmos1xyz", http.MethodGet},
		{spectypes.APIInterfaceGrpc, "cosmos.bank.v1beta1.Query/AllBalances", ""},
	} {
		t.Run(iface.name, func(t *testing.T) {
			parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", iface.name,
				http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
			require.NoError(t, err)
			if closeServer != nil {
				t.Cleanup(closeServer)
			}
			read := func(headers ...pairingtypes.Metadata) (latest, earliest int64, usedDefault bool, sent []pairingtypes.Metadata) {
				t.Helper()
				message, err := parser.ParseMsg(iface.url, nil, iface.method, headers, extensionslib.ExtensionInfo{LatestBlock: 30_000_000})
				require.NoError(t, err)
				latest, earliest = message.RequestedBlock()
				return latest, earliest, message.GetUsedDefaultValue(), message.GetRPCMessage().GetHeaders()
			}
			wantLatest, wantEarliest, wantDefault, _ := read()
			require.EqualValues(t, spectypes.LATEST_BLOCK, wantLatest, "control: with no height the request is about the latest block")

			for _, zero := range []string{"0", "00"} {
				header := pairingtypes.Metadata{Name: cosmosHeightHeader, Value: zero}
				latest, earliest, usedDefault, sent := read(header)
				require.Equal(t, wantLatest, latest, "height %q", zero)
				require.Equal(t, wantEarliest, earliest, "height %q", zero)
				require.Equal(t, wantDefault, usedDefault, "height %q", zero)
				require.Contains(t, sent, header, "the node still gets the header as the client wrote it")
			}

			latest, earliest, _, _ := read(pairingtypes.Metadata{Name: cosmosHeightHeader, Value: "12345"})
			require.Equal(t, [2]int64{12345, 12345}, [2]int64{latest, earliest}, "control: a height is the block the request names")
		})
	}
}

// The answer to a height of 0 lives in the cache as long as any answer about the tip, not as long as
// a final one: once the short lifetime is over the node is asked again (MAG-6712).
func TestCosmosHeightZeroIsNotCachedAsFinal(t *testing.T) {
	rand.InitRandomSeed()
	const (
		tip      = 1000
		path     = "/cosmos/bank/v1beta1/balances/cosmos1xyz"
		lifetime = 500 * time.Millisecond
	)
	parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	require.NoError(t, err)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	primary, _ := startCacheServerWithNonFinalizedTTLForTest(t, lifetime)
	var asked atomic.Int64
	server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, parser, relayEndNode{"node-1", func(w http.ResponseWriter, r *http.Request) {
		relayEndReply(http.StatusOK, fmt.Sprintf(`{"balances":[{"denom":"uatom","amount":"%d"}],"pagination":{"next_key":null,"total":"1"}}`, asked.Add(1)), 0)(w, r)
	}})
	server.cache = primary
	server.chainState = chainstate.New("COSMOSHUB", chainstate.DefaultConfig(6*time.Second))
	server.chainState.SetLatestBlock(tip)
	guid := uint64(8200)
	send := func(height string) *common.RelayResult {
		t.Helper()
		guid++
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
		defer cancel()
		result, err := server.SendRelay(ctx, path, "", http.MethodGet, relayEndNoCustomerID, "", nil, []pairingtypes.Metadata{{Name: cosmosHeightHeader, Value: height}})
		require.NoError(t, err)
		return result
	}
	cached := func(result *common.RelayResult) bool { return result.CacheLookup.ServedTier == common.CacheTierPrimary }

	send("5")
	send("0")
	require.Eventually(t, func() bool { return cached(send("5")) }, 5*time.Second, 20*time.Millisecond, "control: an old height is cached")
	time.Sleep(4 * lifetime)
	require.True(t, cached(send("5")), "control: an old height is final and outlives the short lifetime")
	before := asked.Load()
	require.False(t, cached(send("0")), "the latest state is not served from an entry of a final block")
	require.Equal(t, before+1, asked.Load(), "the node is asked again")
}
