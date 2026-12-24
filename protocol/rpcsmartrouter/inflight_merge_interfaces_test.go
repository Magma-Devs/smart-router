package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// The in-flight merge inside one router process on the interfaces other than JSON-RPC, and on the
// gRPC cache server.

// mergeCosmosRouter is a COSMOSHUB router for apiInterface over one node, run with
// --inflight-merge pod.
func mergeCosmosRouter(t *testing.T, apiInterface string, node http.HandlerFunc) (*RPCSmartRouterServer, seriesReader) {
	t.Helper()
	cache, _ := valkeyCacheForTest(t)
	server := newRelayEndServer(t, "COSMOSHUB", apiInterface, relayEndSpecParser(t, "COSMOSHUB", apiInterface), relayEndNode{"node-a", node})
	server.cache = cache
	server.chainState = freshTip("COSMOSHUB", decisionTip)
	read := additionalCacheMetricsOf(server)
	server.setInflightMerge(inflightMergePod, 2*time.Second)
	return server, read
}

// clientCall is one client request, in the parts a listener hands the router.
type clientCall struct{ method, path, body string }

// callTogether sends calls at once, each as its own client request, and returns their answers in
// order. GUIDs start at firstGUID.
func callTogether(t *testing.T, server *RPCSmartRouterServer, firstGUID uint64, calls []clientCall) []mergeAnswer {
	t.Helper()
	answers := make([]mergeAnswer, len(calls))
	var wait sync.WaitGroup
	for i, call := range calls {
		wait.Add(1)
		go func() {
			defer wait.Done()
			start := time.Now()
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), firstGUID+uint64(i)), relayEndShortWait)
			defer cancel()
			result, err := server.SendRelay(ctx, call.path, call.body, call.method, relayEndNoCustomerID, "", nil, nil)
			answers[i] = mergeAnswer{result, err, time.Since(start)}
		}()
	}
	wait.Wait()
	return answers
}

// Identical REST reads at once make one provider call, and every caller gets the node's body. A
// read of another path at the same block is not joined to them.
func TestInflightMerge_REST(t *testing.T) {
	rand.InitRandomSeed()
	taken := &atomic.Int32{}
	server, read := mergeCosmosRouter(t, spectypes.APIInterfaceRest, func(w http.ResponseWriter, r *http.Request) {
		taken.Add(1)
		relayEndReply(http.StatusOK, `{"block":{"header":{"path":"`+r.URL.Path+`"}}}`, 300*time.Millisecond)(w, r)
	})
	block := clientCall{http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/100", ""}
	calls := []clientCall{block, block, block, {http.MethodGet, "/cosmos/base/tendermint/v1beta1/validatorsets/100", ""}}
	for i, answer := range callTogether(t, server, 21000, calls) {
		require.NoError(t, answer.err)
		require.JSONEq(t, `{"block":{"header":{"path":"`+calls[i].path+`"}}}`, string(answer.result.Reply.Data))
	}
	require.Equal(t, int32(2), taken.Load(), "one provider call per path")
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
}

// Identical Tendermint RPC reads at once make one provider call, whether they come as JSON-RPC
// bodies or as URIs, and each caller gets the id it sent.
func TestInflightMerge_TendermintRPC(t *testing.T) {
	rand.InitRandomSeed()
	node := func(taken *atomic.Int32) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			call := struct {
				ID json.RawMessage `json:"id"`
			}{json.RawMessage(`-1`)}
			_ = json.NewDecoder(r.Body).Decode(&call)
			taken.Add(1)
			relayEndReply(http.StatusOK, `{"jsonrpc":"2.0","id":`+string(call.ID)+`,"result":{"block":{"header":{"height":"100"}}}}`, 300*time.Millisecond)(w, r)
		}
	}
	body := func(id string) clientCall {
		return clientCall{"", "", `{"jsonrpc":"2.0","id":` + id + `,"method":"block","params":{"height":"100"}}`}
	}
	uri := clientCall{"", "block?height=100", ""}

	for name, tc := range map[string]struct {
		calls []clientCall
		ids   []string
	}{
		"bodies": {[]clientCall{body(`7`), body(`8`), body(`"nine"`)}, []string{`7`, `8`, `"nine"`}},
		// A URI carries no id. The leader gets the node's reply, under -1, and the others what a cache
		// hit gets, which is written under "-1".
		"URIs": {[]clientCall{uri, uri, uri}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			taken := &atomic.Int32{}
			server, read := mergeCosmosRouter(t, spectypes.APIInterfaceTendermintRPC, node(taken))
			for i, answer := range callTogether(t, server, 21100, tc.calls) {
				require.NoError(t, answer.err)
				require.JSONEq(t, `{"block":{"header":{"height":"100"}}}`, replyResult(t, answer.result))
				want := `"-1"`
				if tc.ids != nil {
					want = tc.ids[i]
				} else if answer.result.ProviderInfo.ProviderAddress != "" {
					want = `-1`
				}
				require.Equal(t, want, replyID(t, answer.result))
			}
			require.Equal(t, int32(1), taken.Load())
			require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
		})
	}
}

// slowGRPCNode answers every gRPC call SERVING after delay, and serves no reflection.
func slowGRPCNode(t *testing.T, delay time.Duration) (addr string, calls *atomic.Int32) {
	t.Helper()
	calls = &atomic.Int32{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	node := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if method, _ := grpc.MethodFromServerStream(stream); strings.HasPrefix(method, "/grpc.reflection.") {
			return status.Error(codes.Unimplemented, "this node serves no reflection")
		}
		calls.Add(1)
		if err := stream.RecvMsg(&grpc_health_v1.HealthCheckRequest{}); err != nil {
			return err
		}
		time.Sleep(delay)
		return stream.SendMsg(&grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING})
	}))
	go func() { _ = node.Serve(listener) }()
	t.Cleanup(node.Stop)
	return listener.Addr().String(), calls
}

// Identical gRPC reads at once, through the router's own gRPC listener, make one provider call, and
// every caller gets the node's message. A read with another message is not joined to them.
func TestInflightMerge_GRPC(t *testing.T) {
	cache, _ := valkeyCacheForTest(t)
	addr, calls := slowGRPCNode(t, 300*time.Millisecond)
	var read seriesReader
	client, _, _ := startProtobufCheckRouterConfigured(t, func(server *RPCSmartRouterServer) {
		var spec spectypes.Spec
		require.NoError(t, json.Unmarshal([]byte(`{
      "index": "GRPCTEST", "name": "gRPC test", "enabled": true, "average_block_time": 1000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [{"name": "`+protobufCheckReadMethod+`", "enabled": true, "compute_units": 10,
          "block_parsing": {"parser_arg": ["latest"], "parser_func": "DEFAULT"},
          "category": {"deterministic": true, "stateful": 0}}]
      }]
    }`), &spec))
		server.chainParser.SetSpec(spec)
		server.cache = cache
		server.chainState = freshTip("GRPCTEST", decisionTip)
		read = additionalCacheMetricsOf(server)
		server.setInflightMerge(inflightMergePod, 2*time.Second)
	}, protobufCheckReadMethod, protobufCheckWriteMethod, addr)

	message := func(service string) []byte {
		body, err := proto.Marshal(&grpc_health_v1.HealthCheckRequest{Service: service})
		require.NoError(t, err)
		return body
	}
	bodies := [][]byte{message("x"), message("x"), message("x"), message("y")}
	replies, errs := make([][]byte, len(bodies)), make([]error, len(bodies))
	var wait sync.WaitGroup
	for i, body := range bodies {
		wait.Add(1)
		go func() {
			defer wait.Done()
			replies[i], _, errs[i] = invokeRaw(t, client, protobufCheckReadMethod, body)
		}()
	}
	wait.Wait()
	for i := range bodies {
		require.NoError(t, errs[i])
		answer := &grpc_health_v1.HealthCheckResponse{}
		require.NoError(t, proto.Unmarshal(replies[i], answer))
		require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, answer.GetStatus())
	}
	require.Equal(t, int32(2), calls.Load(), "one provider call per message")
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
}

// The pod layer needs nothing of the cache backend beyond a lookup and a write: on the gRPC cache
// server identical reads at once make one provider call too, and the one entry it writes serves the
// next request.
func TestInflightMerge_OnTheGRPCCacheServer(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := startCacheServerForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)})
	for i, answer := range sendTogether(t, server, 21300, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")}) {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(i+1), replyID(t, answer.result))
		require.Equal(t, `"0x10"`, replyResult(t, answer.result))
	}
	require.Equal(t, int32(1), taken.Load())
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
	require.Eventually(t, func() bool { return flightsOut(server) == 0 }, 3*time.Second, 5*time.Millisecond)

	next := sendAfter(t, server, 0, 21310, balanceWithID(4, "0x64"))
	require.NoError(t, next.err)
	require.Equal(t, "4", replyID(t, next.result))
	require.Equal(t, int32(1), taken.Load(), "the entry the leader wrote")
	require.Equal(t, float64(1), counterSum(t, read, "smartrouter_cache_success_total", map[string]string{"cache_tier": common.CacheTierPrimary}))
}
