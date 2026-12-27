package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-6551: a Tron archive node need not keep balance history, and java-tron keeps none by default.
// Without it, POST /wallet/getaccountbalance answers 200 and a balance of 0 for any account at any
// block, the same bytes as for an account that held nothing. The request names its block, so the
// router filed that 0 as a finalized answer and gave it to every later caller of the block.

const (
	tronTestBalancePath = "/wallet/getaccountbalance"
	tronTestBlockPath   = "/wallet/getblockbynum"
	tronTestTip         = int64(89_086_365)
	tronTestOldBlock    = tronTestTip - 1_000_000 // far past the spec's archive rule, 28,800 blocks
	tronTestBalance     = int64(2_589_774_031_982_424)
)

// tronTestSpec is what these tests need of lava-specs' tron.json, each row as declared there.
const tronTestSpec = `{"proposal":{"specs":[
{"index":"TRX","name":"Tron Mainnet","enabled":true,"block_distance_for_finalized_data":20,"blocks_in_finalization_proof":3,"average_block_time":3000,"allowed_block_lag_for_qos_sync":4,"imports":[],
 "api_collections":[{"enabled":true,"collection_data":{"api_interface":"rest","internal_path":"","type":"POST","add_on":""},
  "apis":[
   {"name":"/wallet/getaccountbalance","block_parsing":{"parser_arg":["0","block_identifier","number"],"parser_func":"PARSE_CANONICAL"},"compute_units":20,"enabled":true,"category":{"deterministic":true,"stateful":0}},
   {"name":"/wallet/getblockbynum","block_parsing":{"parser_arg":["0","num"],"parser_func":"PARSE_CANONICAL"},"compute_units":20,"enabled":true,"category":{"deterministic":true,"stateful":0}},
   {"name":"/wallet/getnowblock","block_parsing":{"parser_arg":["latest"],"parser_func":"DEFAULT"},"compute_units":20,"enabled":true,"category":{"deterministic":false,"stateful":0}}],
  "extensions":[{"name":"archive","cu_multiplier":5,"rule":{"block":28800}}],
  "parse_directives":[
   {"function_tag":"GET_BLOCK_BY_NUM","function_template":"{\"num\":%d}","result_parsing":{"parser_arg":["0","blockID"],"parser_func":"PARSE_CANONICAL"},"api_name":"/wallet/getblockbynum"},
   {"function_tag":"GET_BLOCKNUM","function_template":"{}","result_parsing":{"parser_arg":["0","block_header","raw_data","number"],"parser_func":"PARSE_CANONICAL"},"api_name":"/wallet/getnowblock"},
   {"function_tag":"GET_EARLIEST_BLOCK","function_template":"{\"num\":1}","result_parsing":{"parser_arg":["0","block_header","raw_data","number"],"parser_func":"PARSE_CANONICAL"},"api_name":"/wallet/getblockbynum"}],
  "verifications":[
   {"name":"pruning","parse_directive":{"function_tag":"GET_EARLIEST_BLOCK"},"values":[{"latest_distance":28800},{"extension":"archive","expected_value":"1"}]}]}]}
]}}`

func tronTestBlockID(number int64) string { return fmt.Sprintf("%016x%048x", number, number) }

// javaTronNode answers as java-tron does. It holds every block, so it passes the spec's archive
// check whether or not it keeps balance history.
type javaTronNode struct {
	keepsHistory atomic.Bool
	url          string
}

func newJavaTronNode(t *testing.T) *javaTronNode {
	t.Helper()
	node := &javaTronNode{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var request struct {
			Num   int64 `json:"num"`
			Block struct {
				Number int64 `json:"number"`
			} `json:"block_identifier"`
		}
		_ = json.Unmarshal(body, &request)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case tronTestBalancePath:
			balance := int64(0)
			if node.keepsHistory.Load() {
				balance = tronTestBalance
			}
			_, _ = io.WriteString(w, tronTestBalanceReply(balance, request.Block.Number))
		case tronTestBlockPath:
			_, _ = io.WriteString(w, tronTestBlockReply(request.Num))
		default: // /wallet/getnowblock
			_, _ = io.WriteString(w, tronTestBlockReply(tronTestTip))
		}
	}))
	t.Cleanup(server.Close)
	node.url = server.URL
	return node
}

func tronTestBalanceReply(balance, block int64) string {
	return fmt.Sprintf(`{"balance": %d,"block_identifier": {"hash": "%s","number": %d}}`, balance, tronTestBlockID(block), block)
}

func tronTestBlockReply(number int64) string {
	return fmt.Sprintf(`{"blockID":"%s","block_header":{"raw_data":{"number":%d}}}`, tronTestBlockID(number), number)
}

func tronTestBalanceRequest(block int64) string {
	return fmt.Sprintf(`{"account_identifier":{"address":"TT2T17KZhoDu47i2E4FWxfG79zdkEWkU9N"},"block_identifier":{"hash":"%s","number":%d},"visible":true}`, tronTestBlockID(block), block)
}

func tronTestBlockRequest(block int64) string { return fmt.Sprintf(`{"num":%d}`, block) }

// bootTronTestRouter boots the real router over node, its one provider and an archive one, behind
// cache, and returns once the router knows the tip.
func bootTronTestRouter(t *testing.T, node *javaTronNode, cache performance.CacheBackend) *RPCSmartRouterServer {
	t.Helper()
	specPath := filepath.Join(t.TempDir(), "tron.json")
	require.NoError(t, os.WriteFile(specPath, []byte(tronTestSpec), 0o600))
	server := bootEndpoint(t, "TRX", spectypes.APIInterfaceRest, specPath, []*routersession.RPCStaticProviderEndpoint{{
		Name: "tron-node", ChainID: "TRX", ApiInterface: spectypes.APIInterfaceRest,
		NodeUrls: []common.NodeUrl{{Url: node.url, Addons: []string{"archive"}}},
	}}, nil, cache)
	require.Eventually(t, func() bool { return int64(server.getLatestBlock()) == tronTestTip }, 5*time.Second, 10*time.Millisecond)
	return server
}

// A provider without balance history answers 0 for an old block. The answer is not written, so the
// next caller of that block reaches a provider, which here keeps history and has the balance.
func TestAnAccountBalanceIsNotReplayedFromTheCache(t *testing.T) {
	node := newJavaTronNode(t)
	cacheServer, _ := startCacheServerForTest(t)
	cache := &writeRecordingCache{CacheBackend: cacheServer}
	server := bootTronTestRouter(t, node, cache)
	guid := uint64(6_551_100)
	readBalance := func() *common.RelayResult {
		t.Helper()
		guid++
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, tronTestBalancePath, tronTestBalanceRequest(tronTestOldBlock))
		require.NoError(t, err)
		require.NotNil(t, result.Reply)
		return result
	}
	balanceWritten := func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		return slices.ContainsFunc(cache.written, func(data []byte) bool { return bytes.Contains(data, []byte(`"balance"`)) })
	}

	// The router still reads the block this request names, and sends an old one to an archive node
	// (MAG-5328). Keeping the api out of the cache in the spec would lose that.
	parsed, err := server.ParseRelay(context.Background(), tronTestBalancePath, tronTestBalanceRequest(tronTestOldBlock), http.MethodPost, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	requested, _ := parsed.RequestedBlock()
	require.Equal(t, tronTestOldBlock, requested)
	require.Equal(t, []string{"archive"}, common.GetExtensionNames(parsed.GetExtensions()))

	first := readBalance()
	require.JSONEq(t, tronTestBalanceReply(0, tronTestOldBlock), string(first.Reply.Data), "the caller gets the provider's answer as it is")

	// Control: the block itself, read at the same height, is written and then served from the cache.
	require.Eventually(t, func() bool {
		guid++
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, tronTestBlockPath, tronTestBlockRequest(tronTestOldBlock))
		return err == nil && result.CacheLookup.ServedTier == common.CacheTierPrimary
	}, 5*time.Second, 20*time.Millisecond)

	require.Never(t, balanceWritten, capTestNoWriteWindow, 20*time.Millisecond, "a balance never reaches the cache")

	node.keepsHistory.Store(true)
	second := readBalance()
	require.Equal(t, common.CacheTierNone, second.CacheLookup.ServedTier)
	require.JSONEq(t, tronTestBalanceReply(tronTestBalance, tronTestOldBlock), string(second.Reply.Data), "the next caller is not told 0")
}

// A 0 that is already in the cache, written by a router from before MAG-6551 that shares the cache
// during a rollout, is not served: the lookup reads the same rule as the write (cacheExclusionReason).
func TestAnAccountBalanceAlreadyInTheCacheIsNotServed(t *testing.T) {
	node := newJavaTronNode(t)
	node.keepsHistory.Store(true)
	cacheServer, rcs := startCacheServerForTest(t)
	server := bootTronTestRouter(t, node, cacheServer)

	for i, tc := range []struct {
		name, path, request string
		cached              string // what the older router wrote
		want                string
		wantTier            string
	}{
		{
			name: "a balance comes from the provider", path: tronTestBalancePath, request: tronTestBalanceRequest(tronTestOldBlock),
			cached: tronTestBalanceReply(0, tronTestOldBlock), want: tronTestBalanceReply(tronTestBalance, tronTestOldBlock), wantTier: common.CacheTierNone,
		},
		{
			// Control: an entry written this way is one the lookup finds.
			name: "a block comes from the cache", path: tronTestBlockPath, request: tronTestBlockRequest(tronTestOldBlock),
			cached: `{"blockID":"from the cache"}`, want: `{"blockID":"from the cache"}`, wantTier: common.CacheTierPrimary,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := server.ParseRelay(context.Background(), tc.path, tc.request, http.MethodPost, relayEndNoCustomerID, "", nil)
			require.NoError(t, err)
			key, _, err := parsed.HashCacheRequest("TRX")
			require.NoError(t, err)
			require.NoError(t, cacheServer.SetEntry(context.Background(), &pairingtypes.RelayCacheSet{
				RequestHash:      key,
				ChainId:          "TRX",
				RequestedBlock:   tronTestOldBlock,
				SeenBlock:        tronTestTip,
				Response:         &pairingtypes.RelayReply{Data: []byte(tc.cached), LatestBlock: tronTestTip},
				Finalized:        true,
				AverageBlockTime: int64(3 * time.Second),
				StatusCode:       http.StatusOK,
			}))
			require.Eventually(t, func() bool {
				return directGetOn(rcs, "TRX", key, tronTestOldBlock, tronTestTip).GetReply() != nil
			}, 3*time.Second, 20*time.Millisecond, "the older router's entry is in the cache")

			result, err := sendRelayEnd(t, server, uint64(6_551_200+i), relayEndShortWait, tc.path, tc.request)
			require.NoError(t, err)
			require.NotNil(t, result.Reply)
			require.JSONEq(t, tc.want, string(result.Reply.Data))
			require.Equal(t, tc.wantTier, result.CacheLookup.ServedTier)
		})
	}
}

// The list is read by the spec's api name and for REST only, whatever the spec's deterministic flag
// says.
func TestCacheExclusionReasonRefusesTronAccountBalance(t *testing.T) {
	message := func(name, apiInterface string) chainlib.ProtocolMessage {
		return chainlib.NewProtocolMessage(&mockChainMessage{
			apiInterface: apiInterface,
			api:          &spectypes.Api{Name: name, Category: spectypes.SpecCategory{Deterministic: true}},
		}, nil, nil, "test-dapp", "127.0.0.1")
	}
	balance := message(tronTestBalancePath, spectypes.APIInterfaceRest)
	require.Equal(t, "never-cache", cacheExclusionReason(balance))
	require.Contains(t, cacheExclusionWhy(balance), "/wallet/getaccountbalance answers 0 from a provider that keeps no balance history")
	require.Empty(t, cacheExclusionReason(message(tronTestBlockPath, spectypes.APIInterfaceRest)), "a read that is the same everywhere stays cacheable")
	require.Empty(t, cacheExclusionReason(message(tronTestBalancePath, spectypes.APIInterfaceJsonRPC)), "read for REST only")
}
