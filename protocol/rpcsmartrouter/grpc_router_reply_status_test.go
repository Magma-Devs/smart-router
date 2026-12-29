package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// MAG-5131: when the router answers a gRPC call itself, the status is the one the rulebook gives
// its router error, and the reply names that router error in the Router-Error trailer and in a
// google.rpc.ErrorInfo detail, with the request id. A node's reply passes on with neither. These
// tests drive a real router's gRPC listener over real gRPC nodes.

// requireGRPCRouterReply checks that err and trailer are a reply the router wrote itself: status
// code, the router error's name in Router-Error and as the reason of the status's one ErrorInfo
// detail (domain "smartrouter"), and the request id in router-guid and in the detail. It returns
// the detail's metadata.
func requireGRPCRouterReply(t *testing.T, err error, trailer metadata.MD, code codes.Code, routerError chainlib.RouterReplyCode) map[string]string {
	t.Helper()
	require.Error(t, err)
	st := status.Convert(err)
	require.Equal(t, code, st.Code(), "%s", st.Message())
	require.Equal(t, []string{routerError.Name}, trailer.Get(common.ROUTER_ERROR_HEADER_NAME), "the router error in Router-Error")
	guid := trailer.Get(common.GUID_HEADER_NAME)
	require.Len(t, guid, 1, "the reply carries the request id")
	details := st.Details()
	require.Len(t, details, 1, "one detail, the router's ErrorInfo")
	info, ok := details[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "an ErrorInfo detail, not %T", details[0])
	require.Equal(t, routerError.Name, info.GetReason())
	require.Equal(t, "smartrouter", info.GetDomain())
	require.Equal(t, guid[0], info.GetMetadata()["guid"], "the detail names the request id router-guid carries")
	return info.GetMetadata()
}

// requireNoGRPCRouterError checks that err and trailer are a node's reply the router passed on: no
// Router-Error, and no ErrorInfo detail of the router's.
func requireNoGRPCRouterError(t *testing.T, err error, trailer metadata.MD) {
	t.Helper()
	require.Empty(t, trailer.Get(common.ROUTER_ERROR_HEADER_NAME), "a node's reply carries no router error")
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			require.NotEqual(t, "smartrouter", info.GetDomain(), "a node's reply carries no router error")
		}
	}
}

// closedGRPCAddress is an address nothing listens on: a dial to it is refused.
func closedGRPCAddress(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

// shortRouterBudget makes the router's own budget for a request 300 ms, so a test whose providers
// never answer ends at the router's deadline long before its client's.
func shortRouterBudget(t *testing.T) {
	t.Helper()
	original := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond
	t.Cleanup(func() { common.DefaultTimeout = original })
}

// quickReadAPI is a read whose attempt window is 200 ms (shortRouterBudget).
var quickReadAPI = fmt.Sprintf(`{"name": %q, "enabled": true, "compute_units": 10, "timeout_ms": 200, "category": {"deterministic": false, "stateful": 0}}`, replyLostMethod)

// Ticket test 1: every provider refuses the connection. The router answers UNAVAILABLE,
// NO_PROVIDER_ANSWER: not processed, safe to try again. The router's connector tries a refused
// dial for about 12 s before it gives the call up, inside the request's 30 s budget, so the caller
// here waits longer than both.
func TestGRPCListener_EveryProviderRefusingTheConnectionIsUnavailable(t *testing.T) {
	client := startGRPCRouterOverNodes(t, replyLostAPI(common.NO_STATE),
		grpcReplyLostNode{"node-a", closedGRPCAddress(t)}, grpcReplyLostNode{"node-b", closedGRPCAddress(t)})

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var trailer metadata.MD
	err := client.Invoke(ctx, "/"+replyLostMethod, wrapperspb.Int64(5), &wrapperspb.Int64Value{}, grpc.Trailer(&trailer))
	requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyNoProviderAnswer)
	require.Equal(t, "no provider answered the request", status.Convert(err).Message())
}

// Ticket tests 2 and 12: a node that answers DEADLINE_EXCEEDED itself, and providers that never
// answer within the router's budget, end with the same status. Only the second is the router's
// reply: it names NO_PROVIDER_ANSWER, and the node's carries no router error and keeps its words.
func TestGRPCListener_ANodesDeadlineAndEveryProviderSilentAreToldApartByTheRouterError(t *testing.T) {
	shortRouterBudget(t)

	t.Run("a node that answers DEADLINE_EXCEEDED itself", func(t *testing.T) {
		node := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
			return nil, status.Error(codes.DeadlineExceeded, "the node ran out of its own time")
		})
		client := startGRPCRouterOverNodes(t, quickReadAPI, grpcReplyLostNode{"node-a", node})

		_, trailer, err := callRouter(t, client, "")
		require.Equal(t, codes.DeadlineExceeded, status.Code(err), "%v", err)
		require.Equal(t, "the node ran out of its own time", status.Convert(err).Message(), "the node's own words")
		requireNoGRPCRouterError(t, err, trailer)
	})

	t.Run("every provider silent", func(t *testing.T) {
		addrA, callsA := startGRPCNodeAnsweringAfter(t, 10*time.Second)
		addrB, callsB := startGRPCNodeAnsweringAfter(t, 10*time.Second)
		client := startGRPCRouterOverNodes(t, quickReadAPI, grpcReplyLostNode{"node-a", addrA}, grpcReplyLostNode{"node-b", addrB})

		_, trailer, err := callRouter(t, client, "")
		requireGRPCRouterReply(t, err, trailer, codes.DeadlineExceeded, chainlib.RouterReplyNoProviderAnswer)
		require.True(t, strings.HasPrefix(status.Convert(err).Message(), "no provider answered within "), status.Convert(err).Message())
		require.Positive(t, callsA.Load()+callsB.Load(), "the request was sent")
	})
}

// Ticket test 11: on a read, a node's reply always wins. One provider answers with an error status
// and the other cuts the call without a reply: the client gets that provider's status and message,
// not the router's reply.
func TestGRPCListener_OnAReadANodesReplyWinsOverTheRouters(t *testing.T) {
	answering := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
		return nil, status.Error(codes.NotFound, "no such object")
	})
	cutting, _ := startCuttingGRPCNode(t, replyLostCut{reset: true})
	client := startGRPCRouterOverNodes(t, replyLostAPI(common.NO_STATE), grpcReplyLostNode{"node-a", answering}, grpcReplyLostNode{"node-b", cutting})

	for _, first := range []string{"node-a", "node-b"} {
		t.Run("asked first: "+first, func(t *testing.T) {
			_, trailer, err := callRouter(t, client, first)
			require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
			require.Equal(t, "no such object", status.Convert(err).Message())
			requireNoGRPCRouterError(t, err, trailer)
		})
	}
}

// Ticket test 13: a write whose outcome is unknown is UNKNOWN with the hash, whatever the node sent,
// here a node's UNAVAILABLE, never UNAVAILABLE itself. The reply keeps its OUTCOME_UNKNOWN sentence,
// and its ErrorInfo detail carries the outcome and the hash the trailers carry. The write is sent once.
func TestGRPCListener_AWriteWhoseOutcomeIsUnknownIsUnknownWithItsHash(t *testing.T) {
	withFreshRelayHoldoff(t)
	var calls atomic.Int32
	node := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
		calls.Add(1)
		return nil, status.Error(codes.Unavailable, "node is shutting down")
	})
	apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
	client := startGRPCRouterWithReceiveLimit(t, "COSMOSHUB", apis, []grpcReplyLostNode{{name: "node-a", addr: node}}, nil, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var reply []byte
	var trailer metadata.MD
	err := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, []byte{10, 3, 1, 2, 3, 16, 2}, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Trailer(&trailer))

	info := requireGRPCRouterReply(t, err, trailer, codes.Unknown, chainlib.RouterReplyOutcomeUnknown)
	hash := trailer.Get(common.TX_HASH_HEADER_NAME)
	require.Len(t, hash, 1)
	require.NotEmpty(t, hash[0])
	require.Equal(t, []string{writeOutcomeUnknown}, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, writeOutcomeUnknown, info["write_outcome"])
	require.Equal(t, hash[0], info["tx_hash"], "the detail names the hash Router-Tx-Hash carries")
	require.True(t, strings.HasPrefix(status.Convert(err).Message(), "OUTCOME_UNKNOWN: "), status.Convert(err).Message())
	require.Contains(t, status.Convert(err).Message(), hash[0])
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int32(1), calls.Load(), "the write is sent once")
}

// A sticky session whose provider was removed from the config moves to one that is there (MAG-6881),
// under --shared-state as without it: the call is served, once, and the session stays on the provider
// that served it.
//
// A cache server older than MAG-6881 cannot move the claim. The claim is then a hard pin on a provider
// that cannot be asked, and the router answers UNAVAILABLE, PROVIDER_UNAVAILABLE, and asks no provider
// (decision D16). A write is told it was not sent (Router-Write-Outcome: not_sent, also in the
// detail), never UNKNOWN: nothing ran, and it is safe to send again.
func TestGRPCListener_AStickyRequestWhoseProviderLeftTheConfig(t *testing.T) {
	for _, tc := range []struct{ write, olderCacheServer bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		write := tc.write
		t.Run(fmt.Sprintf("write=%t older cache server=%t", write, tc.olderCacheServer), func(t *testing.T) {
			addrA, callsA := startGRPCNodeAnsweringAfter(t, 0)
			addrB, callsB := startGRPCNodeAnsweringAfter(t, 0)
			router := startGRPCRouterOverSlowNodes(t, write, []string{addrA, addrB})
			csm := router.server.sessionManager
			csm.SetSharedStickyStore(&stickyClaimsTestRegistry{claims: map[string]string{}, noReplace: tc.olderCacheServer}, 15*time.Minute)

			call := func() (metadata.MD, error) {
				return callGRPCRouter(t, router.client, relayEndGRPCMethod, common.STICKINESS_HEADER_NAME, "session-1")
			}
			_, err := call()
			require.NoError(t, err, "the session's first request is served, and claims its provider")
			require.Equal(t, int64(1), callsA.Load()+callsB.Load(), "one provider served it")
			claimed, kept := 0, 1
			if callsB.Load() == 1 {
				claimed, kept = 1, 0
			}

			// The claimed provider leaves the config: the pairing now holds the other one only.
			remaining := routersession.NewProviderSessions(router.names[kept], []*routersession.Endpoint{router.endpoints[kept]}, 100000, 1, 1)
			remaining.StaticProvider = true
			require.NoError(t, csm.UpdateAllProviders(2, map[uint64]*routersession.ProviderSessions{0: remaining}, map[uint64]*routersession.ProviderSessions{}))
			csm.SetConfiguredProviderNames([]string{router.names[kept]})
			before := callsA.Load() + callsB.Load()

			trailer, err := call()
			if !tc.olderCacheServer {
				require.NoError(t, err, "the session moves to the provider that is left")
				_, err = call()
				require.NoError(t, err)
				time.Sleep(100 * time.Millisecond)
				require.Equal(t, before+2, callsA.Load()+callsB.Load(), "each call was sent once")
				require.Equal(t, int64(2), []*atomic.Int64{callsA, callsB}[kept].Load(), "to the provider that is left")
				return
			}
			info := requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyProviderUnavailable)
			require.NotContains(t, status.Convert(err).Message(), router.names[claimed], "the reply never says which provider, or why")
			time.Sleep(100 * time.Millisecond)
			require.Equal(t, before, callsA.Load()+callsB.Load(), "no provider was called")
			require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
			if write {
				require.Equal(t, []string{writeOutcomeNotSent}, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME))
				require.Equal(t, writeOutcomeNotSent, info["write_outcome"])
			} else {
				require.Empty(t, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME), "a read has no write outcome")
				require.NotContains(t, info, "write_outcome")
			}
		})
	}
}

// Decision D16: a call pinned with router-select-provider to a provider its own router-providers-block
// names cannot be asked. The router refuses it before any provider is called ("Selected provider
// cannot be retried") and answers UNAVAILABLE, PROVIDER_UNAVAILABLE, as relay_end records it
// (PinnedProviderUnavailable). A write is told it was not sent, also in the detail.
func TestGRPCListener_APinOnAProviderTheCallBlocksIsUnavailable(t *testing.T) {
	const writeMethod = "test.v1.Node/Send"
	var calls atomic.Int32
	node := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
		calls.Add(1)
		return []byte{0x08, 0x01}, nil
	})
	client := startRelayEndGRPCRouter(t,
		`{"name": "`+relayEndGRPCMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}},`+
			`{"name": "`+writeMethod+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}}`, node)

	for _, tc := range []struct {
		method string
		write  bool
	}{{relayEndGRPCMethod, false}, {writeMethod, true}} {
		t.Run(tc.method, func(t *testing.T) {
			trailer, err := callGRPCRouter(t, client, tc.method,
				common.SELECT_PROVIDER_HEADER_NAME, "grpc-node",
				common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME, "grpc-node")
			info := requireGRPCRouterReply(t, err, trailer, codes.Unavailable, chainlib.RouterReplyProviderUnavailable)
			require.Equal(t, "Selected provider cannot be retried", status.Convert(err).Message(), "the refusal's own sentence")
			require.Empty(t, trailer.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "no provider was asked")
			if tc.write {
				require.Equal(t, []string{writeOutcomeNotSent}, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME))
				require.Equal(t, writeOutcomeNotSent, info["write_outcome"])
			} else {
				require.Empty(t, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME), "a read has no write outcome")
				require.NotContains(t, info, "write_outcome")
			}
		})
	}
	time.Sleep(100 * time.Millisecond)
	require.Zero(t, calls.Load(), "no provider was called")
}

// A gRPC call on a chain spec switched off as a whole ("enabled": false) fails to parse before any
// provider is picked: the parser holds no collection for it (common.APINotSupportedError). The
// router does not serve the method (D13), so the client gets the call gate's refusal of a method the
// spec switches off: UNIMPLEMENTED, REQUEST_REFUSED, "The router does not serve this method". No
// node is called and no provider is blamed. It was INTERNAL, ROUTER_FAULT, "the router could not
// complete the request".
func TestGRPCListener_ACallOnASpecSwitchedOffAsAWholeIsRefused(t *testing.T) {
	node, addr := startCountingTestNode(t, true)
	router := startCallShapeRouter(t, true, addr)
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(`{
      "index": "GRPCTEST", "name": "gRPC test", "enabled": false, "average_block_time": 1000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [{"name": "`+callShapeUnary+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 0}}]
      }]
    }`), &spec))
	router.server.chainParser.SetSpec(spec)

	var trailer metadata.MD
	_, err := testgrpc.NewTestServiceClient(router.client).UnaryCall(callCtx(t), &testgrpc.SimpleRequest{}, grpc.Trailer(&trailer))
	requireGRPCRouterReply(t, err, trailer, codes.Unimplemented, chainlib.RouterReplyRequestRefused)
	require.Equal(t, "The router does not serve this method", status.Convert(err).Message())
	require.Zero(t, node.calls.Load(), "no node is called")
	router.requireNoProviderBlamed(t)
}
