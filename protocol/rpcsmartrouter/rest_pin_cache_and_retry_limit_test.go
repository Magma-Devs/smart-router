package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

const (
	// restPinTestPath names its height, so a reply can be written to the cache with no known tip.
	restPinTestPath = "/cosmos/base/tendermint/v1beta1/blocks/17"
	restPinTestBody = `{"block_id":{"hash":"AAEC"},"block":{"header":{"chain_id":"cosmoshub-4","height":"17"}}}`
)

// countedRESTNode is a COSMOSHUB upstream that answers status and body and counts its calls.
func countedRESTNode(name string, status int, body string, calls *atomic.Int32) relayEndNode {
	reply := relayEndReply(status, body, 0)
	return relayEndNode{name: name, handler: func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		reply(w, r)
	}}
}

func sendRESTGet(t *testing.T, server *RPCSmartRouterServer, guid uint64, metadata ...pairingtypes.Metadata) *common.RelayResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
	defer cancel()
	result, err := server.SendRelay(ctx, restPinTestPath, "", http.MethodGet, relayEndNoCustomerID, "", nil, metadata)
	require.NoError(t, err)
	require.NotNil(t, result.Reply)
	return result
}

// MAG-5258 item 5 (rulebook Part V, row 14) on REST: a pinned request, by router-select-provider
// or router-stickiness, is answered by its node and never from the cache, and its reply is never
// written to the cache. The rule is MAG-5249's and every interface's; these cases hold it on a
// REST GET through the listener's path (SendRelay), the directives taken from the request's
// headers. The first cache answers every lookup, so a request that read it would get 0xcac4e;
// the second misses every lookup and records every write.
func TestRESTPinnedRequestNeitherReadsNorWritesTheCache(t *testing.T) {
	rand.InitRandomSeed()
	pin := pairingtypes.Metadata{Name: common.SELECT_PROVIDER_HEADER_NAME, Value: "node-1"}
	sticky := pairingtypes.Metadata{Name: common.STICKINESS_HEADER_NAME, Value: "session-1"}
	newServer := func(t *testing.T) (*RPCSmartRouterServer, *atomic.Int32) {
		calls := &atomic.Int32{}
		server := newRelayEndServer(t, "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
			countedRESTNode("node-1", http.StatusOK, restPinTestBody, calls),
			countedRESTNode("node-2", http.StatusOK, restPinTestBody, calls),
		)
		return server, calls
	}

	for i, tc := range []struct {
		name      string
		directive []pairingtypes.Metadata
	}{
		{"pinned with router-select-provider", []pairingtypes.Metadata{pin}},
		{"kept on a node with router-stickiness", []pairingtypes.Metadata{sticky}},
	} {
		t.Run(tc.name+"/never answered from the cache", func(t *testing.T) {
			server, calls := newServer(t)
			cache := &hitCountingCache{}
			server.cache = cache
			result := sendRESTGet(t, server, uint64(5_258_100+i), tc.directive...)
			require.Zero(t, cache.gets.Load(), "a pinned REST request never reads the cache")
			require.EqualValues(t, 1, calls.Load(), "its node answers it")
			require.JSONEq(t, restPinTestBody, string(result.Reply.Data))
		})
		t.Run(tc.name+"/its reply is never written", func(t *testing.T) {
			server, _ := newServer(t)
			backend := &recordingCacheBackend{}
			server.cache = backend
			sendRESTGet(t, server, uint64(5_258_110+i), tc.directive...)
			require.Never(t, func() bool { return len(backend.recorded()) > 0 }, capTestNoWriteWindow, 20*time.Millisecond,
				"a pinned REST request's reply must not reach the cache")
		})
	}

	// The controls: with no directive the same request reads the cache, and on a miss its reply is
	// written, so the harness does reach the cache both ways.
	t.Run("control: no directive is answered from the cache", func(t *testing.T) {
		server, calls := newServer(t)
		cache := &hitCountingCache{}
		server.cache = cache
		result := sendRESTGet(t, server, 5_258_120)
		require.EqualValues(t, 1, cache.gets.Load())
		require.Zero(t, calls.Load(), "the cache answered")
		require.Contains(t, string(result.Reply.Data), "0xcac4e")
	})
	t.Run("control: no directive writes the reply", func(t *testing.T) {
		server, _ := newServer(t)
		backend := &recordingCacheBackend{}
		server.cache = backend
		sendRESTGet(t, server, 5_258_121)
		require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 20*time.Millisecond,
			"a request that pins nothing writes its reply")
	})
}

// MAG-5258 item 6 (rulebook Part V, row 23) on REST: the retry limit is 3, so a read stops after
// its first attempt and three retries, four upstream calls, however many nodes are left. Five
// primaries that all fail and a backup that answers: four primaries are asked, the backup never is,
// since a primary is still left at each retry; a limit of 4 makes a fifth call and a higher one
// reaches the backup. The limit is MAG-5182's default; the test sets it so an earlier test in the
// package that changed relaycore.RelayRetryLimit cannot decide the result.
//
// The primaries answer a proxy's page, a failure that counts at once. When every failure is instead
// the node's own JSON error document, which is held until another provider answers (MAG-5867), the
// read makes one deciding attempt past the limit, and it goes to the backup: a fifth call, the only
// one past the limit.
func TestRESTReadStopsAfterThreeRetries(t *testing.T) {
	rand.InitRandomSeed()
	original := relaycore.RelayRetryLimit
	relaycore.RelayRetryLimit = relaycore.DefaultRelayRetryLimit
	t.Cleanup(func() { relaycore.RelayRetryLimit = original })

	t.Run("a failure that counts at once", func(t *testing.T) {
		primaryCalls, backupCalls := restRetryLimitScene(t, 5_258_200, 5, restRetryLimitPage)
		require.EqualValues(t, 4, primaryCalls, "the first attempt and three retries: four upstream calls, all to primaries")
		require.Zero(t, backupCalls, "the request stops at the limit, before the backup")
	})
	t.Run("every failure held: one deciding attempt reaches the backup", func(t *testing.T) {
		primaryCalls, backupCalls := restRetryLimitScene(t, 5_258_201, 5, restRetryLimitUnavailable)
		require.EqualValues(t, 4, primaryCalls, "the first attempt and three retries, all to primaries")
		require.EqualValues(t, 1, backupCalls, "the deciding attempt: exactly one call past the limit, to the backup")
	})
}

// TestRESTReadWhoseThreePrimariesFailReachesTheBackup is the ticket's T10: three primaries that
// all fail and a backup that answers make four upstream calls, three primaries and then the backup.
func TestRESTReadWhoseThreePrimariesFailReachesTheBackup(t *testing.T) {
	rand.InitRandomSeed()
	original := relaycore.RelayRetryLimit
	relaycore.RelayRetryLimit = relaycore.DefaultRelayRetryLimit
	t.Cleanup(func() { relaycore.RelayRetryLimit = original })

	primaryCalls, backupCalls := restRetryLimitScene(t, 5_258_210, 3, restRetryLimitUnavailable)
	require.EqualValues(t, 3, primaryCalls, "each primary is asked once")
	require.EqualValues(t, 1, backupCalls, "the fourth call goes to the backup")
}

// The primaries' 503s in restRetryLimitScene: the node's own JSON error document, held until another
// provider answers the same read (MAG-5867), and a proxy's page, which counts at once.
const (
	restRetryLimitUnavailable = `{"code":14,"message":"service unavailable"}`
	restRetryLimitPage        = `<html><body><h1>503 Service Temporarily Unavailable</h1></body></html>`
)

// restRetryLimitScene sends one COSMOSHUB REST read to primaries primaries that all answer 503 with
// unavailable and one backup that answers, and returns the calls each tier took.
func restRetryLimitScene(t *testing.T, guid uint64, primaries int, unavailable string) (primaryCalls, backupCalls int32) {
	t.Helper()
	contentType := "application/json"
	if unavailable == restRetryLimitPage {
		contentType = "text/html"
	}
	primaryCount, backupCount := &atomic.Int32{}, &atomic.Int32{}
	nodes := make([]relayEndNode, 0, primaries)
	for i := range primaries {
		nodes = append(nodes, relayEndNode{name: fmt.Sprintf("primary-%d", i+1), handler: func(w http.ResponseWriter, _ *http.Request) {
			primaryCount.Add(1)
			w.Header().Set("Content-Type", contentType)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(unavailable))
		}})
	}
	server, _ := newRelayEndServerWithBackups(t, "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
		nodes, []relayEndNode{countedRESTNode("backup-1", http.StatusOK, restPinTestBody, backupCount)})

	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
	defer cancel()
	_, _ = server.SendRelay(ctx, restPinTestPath, "", http.MethodGet, relayEndNoCustomerID, "", nil, nil)
	return primaryCount.Load(), backupCount.Load()
}
