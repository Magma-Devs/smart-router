package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// A router-extension name the chain's spec does not define changes nothing about a request, so the
// request reads and writes the entry of one without the header, whatever the name (MAG-6687). An
// extension the spec defines keeps an entry of its own. A booted router, one node and a real cache
// server: the requests the node gets say which were answered from the cache.
func TestAnUnknownExtensionNameSharesTheCacheEntry(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	const (
		body   = `{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x00000000000000000000000000000000000000e1","0x10"],"id":1}`
		block  = int64(0x10)
		answer = `{"jsonrpc":"2.0","id":1,"result":"0x5ee"}`
	)
	key, _, err := ethProtocolMessage(t, eth, body, 0).HashCacheRequest("ETH1")
	require.NoError(t, err)

	primary, rcs := startCacheServerForTest(t)
	var asked atomic.Int64
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
		relayEndNode{"node-1", func(w http.ResponseWriter, r *http.Request) {
			asked.Add(1)
			relayEndReply(http.StatusOK, answer, 0)(w, r)
		}})
	server.cache = primary
	guid := uint64(8100)
	send := func(header string) *common.RelayResult {
		t.Helper()
		guid++
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body, pairingtypes.Metadata{Name: common.EXTENSION_OVERRIDE_HEADER_NAME, Value: header})
		require.NoError(t, err)
		require.JSONEq(t, answer, string(result.Reply.Data))
		return result
	}

	require.Equal(t, common.CacheTierNone, send("a0").CacheLookup.ServedTier, "nothing is cached yet")
	require.Eventually(t, func() bool { return directGetOn(rcs, "ETH1", key, block, 0).GetReply() != nil }, 5*time.Second, 10*time.Millisecond,
		"the answer is written under the key of a request with no header")

	for i := 1; i <= 6; i++ {
		header := fmt.Sprintf("a%d", i)
		require.Equal(t, common.CacheTierPrimary, send(header).CacheLookup.ServedTier, "router-extension: %s", header)
	}
	require.Equal(t, int64(1), asked.Load(), "one request reached the node for the seven names")

	require.Equal(t, common.CacheTierNone, send("archive").CacheLookup.ServedTier, "archive is an extension the spec defines, with an entry of its own")
	require.Equal(t, int64(2), asked.Load())
}
