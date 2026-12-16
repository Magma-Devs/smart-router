package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	rpcclient "github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MAG-4730: a new subscription went to one endpoint, and the client got that endpoint's error.
// A primary that refused connections but was still in the tier failed new subscriptions while
// a healthy second primary and the backup tier went untried, until re-verification demoted it
// about two epochs later; HTTP relays had failed over long before. Within one subscribe the
// router now skips every endpoint it already tried and cascades primary → backup, up to the
// relay retry limit, and answers with an error once every endpoint it could try failed.
//
// The upstreams are real servers dialed for real. The tiers are handed to the manager
// directly, which is the runtime state between two re-verify ticks.

// failoverSubscribes is how many subscriptions a scenario opens, each from its own client
// connection on its own params, so none joins another's upstream subscription or inherits its
// sticky endpoint: every one runs the whole selection.
const failoverSubscribes = 10

// failoverOptimizer is how a scenario's tiers are chosen from.
type failoverOptimizer struct {
	name  string
	build func() WebSocketEndpointOptimizer
	// inOrder: first-available tries a tier in configured order, so every subscribe meets the
	// first primary first.
	inOrder bool
}

func failoverOptimizers() []failoverOptimizer {
	return []failoverOptimizer{
		// An untyped nil, so the manager sees no optimizer at all.
		{name: "first available", build: func() WebSocketEndpointOptimizer { return nil }, inOrder: true},
		// The optimizer the router hands both managers. It learns from every failure, so on its
		// own it steered most subscribes off the refusing primary, but not the first (1 of 10
		// failed in the ticket's run).
		{name: "router optimizer", build: func() WebSocketEndpointOptimizer {
			rand.InitRandomSeed() // the optimizer's weighted pick panics on an unseeded protocol rand
			return provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, 1, nil, "ETH")
		}},
	}
}

// wsFailoverChainID is the chain the WebSocket scenarios run on; the error registry reads a
// node's refusal by its family.
const wsFailoverChainID = "ETH"

// wsFailoverNodes are one scenario's WebSocket nodes: two primaries and a backup. A refusing
// node answers every new dial with HTTP 503.
type wsFailoverNodes struct {
	primary1, primary2, backup *mockSubscriptionServer
}

func newWSFailoverManager(t *testing.T, optimizer WebSocketEndpointOptimizer) (*DirectWSSubscriptionManager, wsFailoverNodes) {
	t.Helper()
	newNode := func() *mockSubscriptionServer {
		node := newMockSubscriptionServer()
		// Nothing here reads notifications. A node that pushed them would fill each client's
		// buffer and have it dropped as a slow consumer, which is a different test.
		node.messageInterval = time.Hour
		t.Cleanup(node.Close)
		return node
	}
	nodes := wsFailoverNodes{primary1: newNode(), primary2: newNode(), backup: newNode()}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", wsFailoverChainID, "jsonrpc",
		[]*common.NodeUrl{{Url: nodes.primary1.URL()}, {Url: nodes.primary2.URL()}},
		[]*common.NodeUrl{{Url: nodes.backup.URL()}},
		optimizer, nil)
	// Closed before the nodes: a subscription still open when a node goes away would keep its
	// pool reconnecting with backoff into the next test.
	t.Cleanup(manager.Close)
	return manager, nodes
}

// wsSubscribeLogs subscribes client connection uid to the logs of address. Another address is
// another upstream subscription.
func wsSubscribeLogs(t *testing.T, manager *DirectWSSubscriptionManager, uid, address string) error {
	t.Helper()
	params := []interface{}{"logs", map[string]interface{}{"address": address}}
	body, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "method": "eth_subscribe", "params": params, "id": 1})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: params},
		rawData:               body,
	}
	// The client stays connected until the test ends: a cancelled context is a client that
	// left, and its subscription would be torn down under the assertions.
	ctx, disconnect := context.WithCancel(context.Background())
	t.Cleanup(disconnect)
	_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", uid, nil)
	return err
}

// wsOpenFailoverSubscribes opens failoverSubscribes subscriptions and returns how many failed.
func wsOpenFailoverSubscribes(t *testing.T, manager *DirectWSSubscriptionManager) (failed int) {
	t.Helper()
	for i := range failoverSubscribes {
		if err := wsSubscribeLogs(t, manager, fmt.Sprintf("ws-%d", i), fmt.Sprintf("0x%040x", i)); err != nil {
			t.Logf("subscribe %d failed: %v", i, err)
			failed++
		}
	}
	return failed
}

// TestWSSubscribe_FailsOverPastRefusingEndpoints is MAG-4730's A2 and A3 on WebSocket.
func TestWSSubscribe_FailsOverPastRefusingEndpoints(t *testing.T) {
	for _, optimizer := range failoverOptimizers() {
		t.Run(optimizer.name, func(t *testing.T) {
			// A2: the second primary takes every subscription the first refuses, and the backup
			// tier stays untouched while a primary works.
			t.Run("one primary refusing: the other primary serves", func(t *testing.T) {
				manager, nodes := newWSFailoverManager(t, optimizer.build())
				nodes.primary1.setRefusing(true)

				require.Zero(t, wsOpenFailoverSubscribes(t, manager),
					"subscribes failed while the second primary and the backup were healthy")
				refused := int(nodes.primary1.refusedDials.Load())
				require.LessOrEqual(t, refused, failoverSubscribes, "the refusing primary is tried at most once per subscribe")
				if optimizer.inOrder {
					require.Equal(t, failoverSubscribes, refused, "first-available meets the refusing primary on every subscribe")
				}
				require.Equal(t, failoverSubscribes, nodes.primary2.liveSubscriptions(), "the second primary serves every subscription")
				require.Zero(t, nodes.backup.liveSubscriptions(), "the backup tier is for when every primary failed")
			})

			// A3: the backup takes every subscription once both primaries refused it, each
			// primary tried exactly once per subscribe, before the backup.
			t.Run("every primary refusing: the backup serves", func(t *testing.T) {
				manager, nodes := newWSFailoverManager(t, optimizer.build())
				nodes.primary1.setRefusing(true)
				nodes.primary2.setRefusing(true)

				require.Zero(t, wsOpenFailoverSubscribes(t, manager), "subscribes failed while the backup was healthy")
				require.Equal(t, failoverSubscribes, nodes.backup.liveSubscriptions(), "the backup serves every subscription")
				require.Equal(t, int32(failoverSubscribes), nodes.primary1.refusedDials.Load(), "each primary is tried once per subscribe")
				require.Equal(t, int32(failoverSubscribes), nodes.primary2.refusedDials.Load(), "each primary is tried once per subscribe")
			})
		})
	}
}

// TestWSSubscribe_DeadAffinityEndpointIsSkipped is MAG-4730's A1. A client connection keeps
// the endpoint of its first subscription as its affinity. When that endpoint died, every later
// subscribe on the connection went straight back to it and failed, while the other endpoints
// were never contacted. Now the dead endpoint costs one refused dial, and the subscription and
// the connection's affinity move to the next endpoint.
func TestWSSubscribe_DeadAffinityEndpointIsSkipped(t *testing.T) {
	manager, nodes := newWSFailoverManager(t, nil)
	const uid = "ws-1"
	require.NoError(t, wsSubscribeLogs(t, manager, uid, "0x01"))
	require.Equal(t, 1, nodes.primary1.liveSubscriptions(), "first-available puts the first subscription on the first primary")

	// The first primary goes down: its sockets drop and every new dial is refused. Waiting for
	// the router to redial it means the pool has retired the dead socket rather than handing it
	// to the next subscribe.
	nodes.primary1.setRefusing(true)
	nodes.primary1.dropConnections()
	require.Eventually(t, func() bool { return nodes.primary1.refusedDials.Load() >= 1 },
		5*time.Second, 10*time.Millisecond, "the router must notice the first primary went down")

	for _, address := range []string{"0x02", "0x03"} {
		require.NoError(t, wsSubscribeLogs(t, manager, uid, address),
			"a later subscribe on the connection must not fail on its dead affinity endpoint")
	}
	require.Equal(t, 2, nodes.primary2.liveSubscriptions(), "the later subscriptions go to the second primary")
	affinity, pinned := manager.stickyStore.Get(manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", uid))
	require.True(t, pinned)
	require.Equal(t, nodes.primary2.URL(), affinity.Provider, "the connection's affinity moves to the endpoint that took the subscription")
}

// chargingOptimizer chooses nothing, so a tier falls back to first-available, and counts the
// failures charged against each endpoint.
type chargingOptimizer struct {
	lock    sync.Mutex
	charged map[string]int
}

func (o *chargingOptimizer) ChooseUpstream(context.Context, []string, map[string]struct{}, uint64, int64) []string {
	return nil
}

func (o *chargingOptimizer) AppendRelayData(string, time.Duration, uint64, uint64) {}

func (o *chargingOptimizer) AppendRelayFailure(endpoint string) {
	o.lock.Lock()
	defer o.lock.Unlock()
	o.charged[endpoint]++
}

func (o *chargingOptimizer) failures() map[string]int {
	o.lock.Lock()
	defer o.lock.Unlock()
	failures := make(map[string]int, len(o.charged))
	for endpoint, count := range o.charged {
		failures[endpoint] = count
	}
	return failures
}

// subscribesSeen is how many eth_subscribe calls node was asked.
func subscribesSeen(node *mockSubscriptionServer) int {
	seen := 0
	for _, method := range node.ObservedMethods() {
		if method == "eth_subscribe" {
			seen++
		}
	}
	return seen
}

// A node's refusal ends the failover when every endpoint would repeat it. An HTTP relay stops
// retrying when the error registry rates the node's answer non-retryable, and so does a
// subscribe: the client gets the answer of the one endpoint asked, and no other endpoint is
// subscribed, or charged a failure for a request that was the client's mistake. A refusal the
// registry rates retryable, a method this node does not offer or a rate limit, still moves on
// to the next endpoint, which serves it (MAG-4730).
func TestWSSubscribe_FailsOverOnlyPastRefusalsAnotherEndpointCouldServe(t *testing.T) {
	scenarios := []struct {
		name    string
		refusal rpcclient.JsonError
		// endsFailover is the registry's verdict on the refusal: non-retryable.
		endsFailover bool
	}{
		{
			name:         "invalid params: every endpoint refuses them",
			refusal:      rpcclient.JsonError{Code: -32602, Message: "invalid argument 1: json: cannot unmarshal hex string without 0x prefix"},
			endsFailover: true,
		},
		{
			name:    "a method this node does not offer: another may",
			refusal: rpcclient.JsonError{Code: -32601, Message: "the method eth_subscribe does not exist/is not available"},
		},
		{
			name:    "rate limited: another endpoint is not",
			refusal: rpcclient.JsonError{Code: 429, Message: "Too Many Requests"},
		},
		{
			// The registry rates EVM's -32005 non-retryable, but it is a rate limit: this endpoint's
			// limit, which another endpoint does not share.
			name:    "a rate limit as -32005: another endpoint is not limited",
			refusal: rpcclient.JsonError{Code: -32005, Message: "Limit exceeded"},
		},
		{
			// CometBFT answers -32603 "Internal error" and puts the reason in data. Read from the
			// message alone, the refusal was the node's internal error, and the walk asked every
			// node and charged each.
			name:         "CometBFT: a subscribe query that does not parse, the reason in data",
			refusal:      rpcclient.JsonError{Code: -32603, Message: "Internal error", Data: "failed to parse query: offset 3: unexpected operator ="},
			endsFailover: true,
		},
		{
			// A condition that does not compile is the caller's as well (v0.38 on), behind the same
			// "failed to parse query: ".
			name:         "CometBFT: a subscribe query that does not compile, the reason in data",
			refusal:      rpcclient.JsonError{Code: -32603, Message: "Internal error", Data: "failed to parse query: compile tm.event > 'x': invalid op/arg combination (>, string)"},
			endsFailover: true,
		},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			text := common.JSONRPCErrorText(sc.refusal.Code, sc.refusal.Message, sc.refusal.Data)
			verdict := common.ClassifyNodeErrorForRetry(common.GetChainFamilyOrDefault(wsFailoverChainID), common.TransportJsonRPC, sc.refusal.Code, text)
			require.Equal(t, sc.endsFailover, verdict.IsNonRetryable && !verdict.IsRateLimited, "precondition: the registry's verdict on the answer as a relay reads it, the one an HTTP relay stops on, a rate limit aside")

			optimizer := &chargingOptimizer{charged: map[string]int{}}
			manager, nodes := newWSFailoverManager(t, optimizer)
			// A refusal the registry rates non-retryable is one every node gives; a retryable one
			// is the first primary's alone.
			refusing := []*mockSubscriptionServer{nodes.primary1}
			if sc.endsFailover {
				refusing = append(refusing, nodes.primary2, nodes.backup)
			}
			for _, node := range refusing {
				refusal := sc.refusal
				node.subscribeRefusal.Store(&refusal)
			}

			err := wsSubscribeLogs(t, manager, "ws-1", "0x01")
			require.Equal(t, 1, subscribesSeen(nodes.primary1), "the first primary is asked once")
			if sc.endsFailover {
				var answer *rpcclient.JsonError
				require.ErrorAs(t, err, &answer, "the client gets the node's own answer")
				require.Equal(t, sc.refusal, *answer)
				require.Zero(t, subscribesSeen(nodes.primary2)+subscribesSeen(nodes.backup), "no other endpoint is asked")
				require.Empty(t, optimizer.failures(), "the node answered, and the refusal is not the endpoint's fault: no endpoint is charged")
				return
			}
			require.NoError(t, err, "another endpoint serves what this one refused")
			require.Equal(t, 1, nodes.primary2.liveSubscriptions(), "the second primary takes the subscription")
			require.Zero(t, subscribesSeen(nodes.backup), "the backup tier is for when every primary failed")
		})
	}
}

// The decision reads the error registry's rows for the answer's transport, the rows an HTTP
// relay's retries stop on, through whatever the manager wrapped the answer in; an error no node
// sent never ends the failover. A gRPC node's status reaches a subscribe only from the
// reflection lookup and the stream's opening: its refusal of the request itself arrives later,
// on the stream, where the listener ends the client's stream with it.
func TestEveryEndpointWouldRefuse_ReadsTheErrorRegistry(t *testing.T) {
	endpoints := newSubscriptionEndpoints("test", "no endpoints", wsFailoverChainID, nil, nil, nil)
	jsonRPCAnswerWithData := func(code int, message string, data any) error {
		return fmt.Errorf("failed to create upstream subscription: %w",
			fmt.Errorf("upstream rejected subscribe: %w", &rpcclient.JsonError{Code: code, Message: message, Data: data}))
	}
	jsonRPCAnswer := func(code int, message string) error { return jsonRPCAnswerWithData(code, message, nil) }
	grpcAnswer := func(code codes.Code, message string) error {
		return fmt.Errorf("failed to create stream: %w", status.Error(code, message))
	}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"JSON-RPC invalid params", jsonRPCAnswer(-32602, "invalid params"), true},
		// A node's -32600 is not the caller's (MAG-5248 item 4): another endpoint may serve.
		{"JSON-RPC invalid request", jsonRPCAnswer(-32600, "invalid request"), false},
		{"JSON-RPC method this node does not offer", jsonRPCAnswer(-32601, "the method eth_subscribe does not exist/is not available"), false},
		{"JSON-RPC rate limit", jsonRPCAnswer(429, "Too Many Requests"), false},
		{"EVM rate limit as -32005, which the registry rates non-retryable", jsonRPCAnswer(-32005, "Limit exceeded"), false},
		{"JSON-RPC answer the registry does not know", jsonRPCAnswer(-31999, "the node says something new"), false},
		{"CometBFT internal error whose data is a query that does not parse", jsonRPCAnswerWithData(-32603, "Internal error", "failed to parse query: offset 3: unexpected operator ="), true},
		{"CometBFT internal error whose data is a query that does not compile", jsonRPCAnswerWithData(-32603, "Internal error", "failed to parse query: compile tm.event > 'x': invalid op/arg combination (>, string)"), true},
		{"CometBFT internal error whose data is a query too long", jsonRPCAnswerWithData(-32603, "Internal error", "maximum query length exceeded"), true},
		{"CometBFT internal error whose data is the node's own failure", jsonRPCAnswerWithData(-32603, "Internal error", "failed to subscribe: context deadline exceeded"), false},
		{"gRPC InvalidArgument", grpcAnswer(codes.InvalidArgument, "invalid request"), true},
		{"gRPC Aborted", grpcAnswer(codes.Aborted, "transaction aborted"), true},
		{"gRPC Unavailable", grpcAnswer(codes.Unavailable, "connection refused"), false},
		{"gRPC NotFound", grpcAnswer(codes.NotFound, "service not found"), false},
		{"gRPC Unimplemented", grpcAnswer(codes.Unimplemented, "unknown service grpc.reflection.v1.ServerReflection"), false},
		{"refused dial", fmt.Errorf("failed to get WebSocket connection: %w", errors.New("websocket: bad handshake (HTTP status 503 Service Unavailable)")), false},
		{"dial timeout", fmt.Errorf("failed to get connection: %w", context.DeadlineExceeded), false},
		{"the request's JSON the input message does not read", redactedAttemptError(fmt.Errorf("failed to create stream: %w", fmt.Errorf("failed to parse JSON request: %w: %v", chainlib.ErrSubscriptionRequestNotValidJSON, "bad input"))), true},
		{"the request's binary body the input message does not decode", redactedAttemptError(fmt.Errorf("failed to create stream: %w", fmt.Errorf("failed to parse proto request: %w: %v", chainlib.ErrSubscriptionRequestDoesNotDecode, "cannot parse invalid wire-format data"))), true},
		{"a method the node does not describe as server-streaming", redactedAttemptError(fmt.Errorf("%w: %s", chainlib.ErrSubscriptionMethodNotServerStreaming, streamingMethodPath)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, endpoints.everyEndpointWouldRefuse(tc.err))
		})
	}
}

// redactedAttemptError is a failed attempt's error as the gRPC manager returns it: its text carried
// the node's address, which the manager writes as [address].
func redactedAttemptError(err error) error {
	const nodeURL = "grpc://10.0.0.1:9090"
	redacted := common.WithoutNodeAddress(fmt.Errorf("%w (node 10.0.0.1:9090)", err), nodeURL)
	if redacted.Error() == err.Error()+" (node 10.0.0.1:9090)" {
		panic("precondition: the address is redacted, so the error is wrapped")
	}
	return redacted
}

// grpcFailoverDialTimeout bounds each gRPC dial in these tests. A loopback endpoint is READY in a few
// milliseconds, but under the race detector on a busy machine one has taken over 250 ms, and the walk
// then counted the dial's timeout as the node's fault and asked the next node. A subscribe's dial
// gives up on a refused or closed connection at once (withDialGivingUpOnFailure), so a refusing
// endpoint costs none of it. Only a walk's last attempt waits for a refusing node, for the whole
// limit; the one test that does that sets its own (TestGRPCSubscribe_StopsAtTheRelayRetryLimit).
const grpcFailoverDialTimeout = 2 * time.Second

// refusingGRPCEndpoint accepts every TCP connection and closes it before the HTTP/2 handshake,
// as a node whose gRPC server is down behind its load balancer does: a dial to it never reaches
// READY. dials counts the connections it turned away.
type refusingGRPCEndpoint struct {
	addr  string
	dials atomic.Int32
}

func startRefusingGRPCEndpoint(t *testing.T) *refusingGRPCEndpoint {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	endpoint := &refusingGRPCEndpoint{addr: listener.Addr().String()}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return // the listener closed
			}
			endpoint.dials.Add(1)
			_ = conn.Close()
		}
	}()
	return endpoint
}

// newGRPCFailoverManager points a manager at the given tiers of host:port endpoints.
func newGRPCFailoverManager(t *testing.T, primary, backup []string) *DirectGRPCSubscriptionManager {
	t.Helper()
	manager, endpoints := newUnseededGRPCFailoverManager(t, primary, backup)

	// The method descriptor is seeded into each endpoint's cache, so no subscribe asks
	// reflection, and without a dial: an endpoint's first dial is a subscribe's.
	for _, endpoint := range endpoints {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	return manager
}

// newUnseededGRPCFailoverManager is newGRPCFailoverManager with no method descriptor in any
// endpoint's cache, so each endpoint's first subscribe asks its node's reflection. It returns the
// endpoints, primaries first.
func newUnseededGRPCFailoverManager(t *testing.T, primary, backup []string) (*DirectGRPCSubscriptionManager, []*common.NodeUrl) {
	t.Helper()
	config := DefaultGRPCStreamingConfig()
	config.ConnectionTimeout = grpcFailoverDialTimeout
	return newUnseededGRPCFailoverManagerWithConfig(t, primary, backup, config)
}

// newUnseededGRPCFailoverManagerWithConfig is newUnseededGRPCFailoverManager with config.
func newUnseededGRPCFailoverManagerWithConfig(t *testing.T, primary, backup []string, config *GRPCStreamingConfig) (*DirectGRPCSubscriptionManager, []*common.NodeUrl) {
	t.Helper()
	tier := func(addrs []string) []*common.NodeUrl {
		endpoints := make([]*common.NodeUrl, 0, len(addrs))
		for _, addr := range addrs {
			endpoints = append(endpoints, &common.NodeUrl{Url: "grpc://" + addr, GrpcConfig: common.GrpcConfig{AllowInsecure: true}})
		}
		return endpoints
	}
	primaryTier, backupTier := tier(primary), tier(backup)
	manager := NewDirectGRPCSubscriptionManager(nil, "SUI", spectypes.APIInterfaceGrpc, primaryTier, backupTier, nil, config)
	// Stopped before the upstreams, which were started first.
	t.Cleanup(manager.Stop)
	return manager, append(primaryTier, backupTier...)
}

// grpcOpenFailoverSubscribes opens subscribes streams, each from its own client stream on its
// own request, and returns how many failed.
func grpcOpenFailoverSubscribes(t *testing.T, manager *DirectGRPCSubscriptionManager, subscribes int) (failed int) {
	t.Helper()
	for i := range subscribes {
		message := newGrpcSubscriptionMessageWithRequest(t, []byte(fmt.Sprintf(`{"host":"host-%d"}`, i)))
		if _, _, err := manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", fmt.Sprintf("conn-%d", i), nil); err != nil {
			t.Logf("subscribe %d failed: %v", i, err)
			failed++
		}
	}
	return failed
}

// TestGRPCSubscribe_FailsOverPastRefusingEndpoints is MAG-4730's A2 and A3 on gRPC streaming,
// with first-available selection, which meets the refusing primary first on every subscribe.
func TestGRPCSubscribe_FailsOverPastRefusingEndpoints(t *testing.T) {
	// A2: the second primary opens every stream the first refuses, and the backup tier stays
	// untouched while a primary works.
	t.Run("one primary refusing: the other primary serves", func(t *testing.T) {
		refusing := startRefusingGRPCEndpoint(t)
		primary2, backup := startRestoreUpstream(t), startRestoreUpstream(t)
		manager := newGRPCFailoverManager(t, []string{refusing.addr, primary2.addr}, []string{backup.addr})

		require.Zero(t, grpcOpenFailoverSubscribes(t, manager, failoverSubscribes),
			"subscribes failed while the second primary and the backup were healthy")
		require.Equal(t, int32(failoverSubscribes), refusing.dials.Load(), "first-available tries the refusing primary once on every subscribe")
		require.Eventually(t, func() bool { return primary2.totalOpened() == failoverSubscribes },
			5*time.Second, 10*time.Millisecond, "the second primary serves every stream")
		require.Zero(t, backup.totalOpened(), "the backup tier is for when every primary failed")
	})

	// A3: the backup opens the stream once both primaries refused it. Each subscribe here waits
	// out two dead dials, so it opens fewer.
	t.Run("every primary refusing: the backup serves", func(t *testing.T) {
		const subscribes = 3
		refusing1, refusing2 := startRefusingGRPCEndpoint(t), startRefusingGRPCEndpoint(t)
		backup := startRestoreUpstream(t)
		manager := newGRPCFailoverManager(t, []string{refusing1.addr, refusing2.addr}, []string{backup.addr})

		require.Zero(t, grpcOpenFailoverSubscribes(t, manager, subscribes), "subscribes failed while the backup was healthy")
		require.Eventually(t, func() bool { return backup.totalOpened() == subscribes },
			5*time.Second, 10*time.Millisecond, "the backup serves every stream")
		require.Equal(t, int32(subscribes), refusing1.dials.Load(), "each primary is tried once on every subscribe, before the backup")
		require.Equal(t, int32(subscribes), refusing2.dials.Load(), "each primary is tried once on every subscribe, before the backup")
	})
}

// A rate-limit hold-off passes an endpoint over only while a ready one is left to try. Once the
// ready primary failed this subscribe, the held-off primary is next: not the backup tier, and
// not an error with a primary never tried (MAG-4730).
func TestSelectEndpoint_HeldOffEndpointIsTriedOnceTheReadyOneFailed(t *testing.T) {
	for _, manager := range subscriptionManagerCases() {
		t.Run(manager.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t) // before the build: the gRPC manager keeps the registry it was built with
			heldOff, ready, backup := manager.url("primary-1"), manager.url("primary-2"), manager.url("backup-1")
			cascade := manager.build([]*common.NodeUrl{{Url: heldOff}, {Url: ready}}, []*common.NodeUrl{{Url: backup}}, nil)
			registry.RecordRateLimit(heldOff, heldOff, time.Minute)

			ep, err := cascade.selectEndpoint(context.Background(), "client-1", "")
			require.NoError(t, err)
			require.Equal(t, ready, ep.Url, "the ready primary goes first")

			ep, err = cascade.selectUntriedEndpoint(context.Background(), "client-1", "", map[string]struct{}{ready: {}})
			require.NoError(t, err)
			require.Equal(t, heldOff, ep.Url, "with the ready primary tried, the held-off primary is next")
		})
	}
}

// The urls a subscribe already tried are taken out at the top of selection, before the sticky
// check, the rotation ranks and the hold-off read anything, so each of them ranks only what is
// left (MAG-4730). Taken out later, the url that ranked best would still set the bar: a sticky url
// out of rotation would be passed over for an in-rotation url this subscribe had already failed
// on, and the last chance would give the client another url instead of its own.
func TestSelectUntriedEndpoint_ReadsTheStickyAndTheRanksAmongTheUntried(t *testing.T) {
	for _, manager := range subscriptionManagerCases() {
		t.Run(manager.name, func(t *testing.T) {
			for _, sc := range []struct {
				name            string
				primary, backup []string
				stalled, off    []string
				sticky          string
				tried           []string
				want            string // "" is the manager's error
			}{
				{
					name:    "a sticky url out of rotation is kept once the url that ranked better was tried",
					primary: []string{"primary-1", "primary-2", "sticky"}, stalled: []string{"primary-2", "sticky"},
					sticky: "sticky", tried: []string{"primary-1"}, want: "sticky",
				},
				{
					name:    "an in-rotation backup goes before a switched-off primary",
					primary: []string{"primary-1", "primary-2"}, backup: []string{"backup-1"}, off: []string{"primary-2"},
					tried: []string{"primary-1"}, want: "backup-1",
				},
				{
					name:    "a tried sticky url is passed over",
					primary: []string{"sticky", "primary-2"},
					sticky:  "sticky", tried: []string{"sticky"}, want: "primary-2",
				},
				{
					name:    "with every url tried, the manager's error comes back",
					primary: []string{"primary-1", "primary-2"}, backup: []string{"backup-1"},
					tried: []string{"primary-1", "primary-2", "backup-1"},
				},
			} {
				t.Run(sc.name, func(t *testing.T) {
					withFreshRelayHoldoff(t) // before the build: the gRPC manager keeps the registry it was built with
					nodes := func(names []string) []*common.NodeUrl {
						urls := make([]*common.NodeUrl, 0, len(names))
						for _, name := range names {
							urls = append(urls, &common.NodeUrl{Url: manager.url(name)})
						}
						return urls
					}
					cascade := manager.build(nodes(sc.primary), nodes(sc.backup), nil)
					rankOf := map[string]int{}
					for _, name := range sc.stalled {
						rankOf[manager.url(name)] = 1
					}
					for _, name := range sc.off {
						rankOf[manager.url(name)] = 2
					}
					cascade.setURLLendRank(func(url string) int { return rankOf[url] })
					if sc.sticky != "" {
						cascade.stickyStore.Set("client-1", &routersession.StickySession{Provider: manager.url(sc.sticky)})
					}
					tried := map[string]struct{}{}
					for _, name := range sc.tried {
						tried[manager.url(name)] = struct{}{}
					}

					ep, err := cascade.selectUntriedEndpoint(context.Background(), "client-1", "", tried)
					if sc.want == "" {
						require.EqualError(t, err, manager.exhausted)
						return
					}
					require.NoError(t, err)
					require.Equal(t, manager.url(sc.want), ep.Url)
				})
			}
		})
	}
}

// An endpoint that fails a client's subscribe stops being the client's affinity, so the client's
// next subscribe does not start on it again (MAG-4730). Selection leaves a tried url out from the
// start, which holds within one walk; the walk drops the affinity itself. It stays when the
// failure was not the endpoint's: a refusal every node would give, or a client that left. An
// affinity that names another endpoint stays too.
func TestSubscribeWithFailover_DropsTheAffinityToAnEndpointThatFailed(t *testing.T) {
	const client = "client-1"
	primary := []*common.NodeUrl{{Url: "wss://primary-1"}, {Url: "wss://primary-2"}}
	refused := fmt.Errorf("failed to get WebSocket connection: %w", errors.New("websocket: bad handshake (HTTP status 503 Service Unavailable)"))
	invalidParams := fmt.Errorf("failed to create upstream subscription: %w", &rpcclient.JsonError{Code: -32602, Message: "invalid params"})
	rateLimited := fmt.Errorf("failed to create upstream subscription: %w", &rpcclient.JsonError{Code: 429, Message: "Too Many Requests"})
	unknownAnswer := fmt.Errorf("failed to create upstream subscription: %w", &rpcclient.JsonError{Code: 1013, Message: "Transaction Already Imported"})
	for _, answer := range []error{rateLimited, unknownAnswer} {
		var node *rpcclient.JsonError
		require.ErrorAs(t, answer, &node)
		verdict := common.ClassifyNodeErrorForRetry(common.GetChainFamilyOrDefault(wsFailoverChainID), common.TransportJsonRPC, node.Code, node.Message)
		require.False(t, verdict.IsNonRetryable || verdict.IsNodeAtFault, "precondition: %v is retryable and not the endpoint's fault", answer)
	}
	dropped := fmt.Errorf("failed to create upstream subscription: %w", errors.New("websocket: close 1006 (abnormal closure): unexpected EOF"))
	upgradeRateLimited := fmt.Errorf("failed to get WebSocket connection: %w", &common.RateLimitedError{})
	for _, tc := range []struct {
		name      string
		sticky    string
		failure   error
		write     bool
		retries   int
		clientCtx func() context.Context
		wantKept  bool
	}{
		{name: "a refused connect drops it", sticky: "wss://primary-1", failure: refused},
		// Retries are left, so the write guard is what ends the walk.
		{name: "a write that stops on a dropped connection drops it", sticky: "wss://primary-1", failure: dropped, write: true, retries: 3},
		{name: "a refusal every node would give keeps it", sticky: "wss://primary-1", failure: invalidParams, wantKept: true},
		{name: "a rate limit, not the endpoint's fault, keeps it", sticky: "wss://primary-1", failure: rateLimited, wantKept: true},
		{name: "a 429 on the WebSocket upgrade keeps it", sticky: "wss://primary-1", failure: upgradeRateLimited, wantKept: true},
		{name: "an answer the registry does not know keeps it", sticky: "wss://primary-1", failure: unknownAnswer, wantKept: true},
		{
			name: "a client that left keeps it", sticky: "wss://primary-1", failure: refused, wantKept: true,
			clientCtx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
		},
		{name: "an affinity naming another endpoint stays", sticky: "wss://primary-2", failure: refused, wantKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			endpoints := newSubscriptionEndpoints("test", "no endpoints", wsFailoverChainID, primary, nil, nil)
			endpoints.relayRetryLimit = func() int { return tc.retries } // none: the walk ends on the failure
			endpoints.stickyStore.Set(client, &routersession.StickySession{Provider: tc.sticky})
			ctx := context.Background()
			if tc.clientCtx != nil {
				ctx = tc.clientCtx()
			}

			asked := 0
			_, err := endpoints.subscribeWithFailover(ctx, client, "", primary[0], tc.write, func(_ context.Context, _ *common.NodeUrl) error {
				asked++
				return tc.failure
			})
			require.Error(t, err)
			require.Equal(t, 1, asked)
			affinity, kept := endpoints.stickyStore.Get(client)
			require.Equal(t, tc.wantKept, kept)
			if kept {
				require.Equal(t, tc.sticky, affinity.Provider)
			}
		})
	}
}

// A url whose own pool had no room keeps the client's affinity (MAG-4730): the router refused before
// any contact with the node, which booked nothing there and did not fail. The walk moves on to the
// next url all the same, at a retry limit of 0.
func TestSubscribeWithFailover_APoolWithNoRoomKeepsTheAffinity(t *testing.T) {
	const client = "client-1"
	withFreshRelayHoldoff(t)
	primary := []*common.NodeUrl{{Url: "wss://primary-1"}, {Url: "wss://primary-2"}}
	endpoints := newSubscriptionEndpoints("test", "no endpoints", wsFailoverChainID, primary, nil, nil)
	endpoints.relayRetryLimit = func() int { return 0 }
	endpoints.stickyStore.Set(client, &routersession.StickySession{Provider: primary[0].Url})

	var asked []string
	ep, err := endpoints.subscribeWithFailover(context.Background(), client, "", primary[0], false, func(_ context.Context, endpoint *common.NodeUrl) error {
		asked = append(asked, endpoint.Url)
		if endpoint.Url == primary[0].Url {
			return attemptNotSent(fmt.Errorf("failed to get WebSocket connection: %w", ErrNoFreeUpstreamConnection))
		}
		return nil
	})
	require.NoError(t, err, "the next url takes the subscription")
	require.Equal(t, primary[1].Url, ep.Url)
	require.Equal(t, []string{primary[0].Url, primary[1].Url}, asked)
	affinity, kept := endpoints.stickyStore.Get(client)
	require.True(t, kept, "the full url did not fail the client")
	require.Equal(t, primary[0].Url, affinity.Provider)
}

// A subscribe stops at the relay retry limit, as an HTTP relay does, primaries and backups alike:
// the first attempt and at most --set-relay-retry-limit more (Omer on MAG-4730, the rule MAG-5092
// set for relays). With every endpoint failing, the walk asks limit+1 of them, primaries first,
// and the client gets the last one's error. A url whose own pool has no room is passed without
// spending a retry, so it is not among the limit+1 (TestXRPLSubscription_AURLWithoutRoomSpendsNoRetry). It used to ask every endpoint, so one subscribe could
// reach every paid backup, and a client whose endpoints drop packets waited a connect timeout for
// each of them.
func TestSubscribeWithFailover_StopsAtTheRelayRetryLimit(t *testing.T) {
	primary := []*common.NodeUrl{{Url: "wss://primary-1"}, {Url: "wss://primary-2"}, {Url: "wss://primary-3"}}
	backup := []*common.NodeUrl{{Url: "wss://backup-1"}, {Url: "wss://backup-2"}, {Url: "wss://backup-3"}}
	var cascade []string
	for _, ep := range append(append([]*common.NodeUrl{}, primary...), backup...) {
		cascade = append(cascade, ep.Url)
	}
	limit := func(n int) func() int { return func() int { return n } }
	for _, tc := range []struct {
		name string
		// retryLimit overrides the flag; nil reads it.
		retryLimit func() int
		asked      []string
	}{
		{"no retries: the first endpoint only", limit(0), cascade[:1]},
		{"a negative limit gives no retries, as it gives a relay none", limit(-2), cascade[:1]},
		{"one retry: the second primary, no backup", limit(1), cascade[:2]},
		{"three retries: the primaries, then the first backup", limit(3), cascade[:4]},
		{"a limit past the endpoints: every endpoint once", limit(10), cascade},
		{"the flag's value", nil, cascade[:min(relaycore.RelayRetryLimit+1, len(cascade))]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			endpoints := newSubscriptionEndpoints("test", "no endpoints", wsFailoverChainID, primary, backup, nil)
			endpoints.relayRetryLimit = tc.retryLimit

			first, err := endpoints.selectEndpoint(context.Background(), "client-1", "")
			require.NoError(t, err)
			var asked []string
			ep, err := endpoints.subscribeWithFailover(context.Background(), "client-1", "", first, false, func(_ context.Context, endpoint *common.NodeUrl) error {
				asked = append(asked, endpoint.Url)
				return fmt.Errorf("failed to get WebSocket connection: %w on %s", errors.New("websocket: bad handshake (HTTP status 503 Service Unavailable)"), endpoint.Url)
			})
			require.Nil(t, ep)
			require.Equal(t, tc.asked, asked, "the endpoints asked, in order")
			require.ErrorContains(t, err, asked[len(asked)-1], "the client gets the last endpoint's error")
		})
	}
}

// The limit holds end to end on both managers, and it bounds the backup tier too: with one
// retry and both primaries refusing, the subscribe fails without the backup being asked. It also
// bounds a refusal every node gives that the registry rates retryable (a method no node offers):
// limit+1 endpoints are asked, not every one (Anna's note 677-2 on #677), and none is charged,
// since the refusal is not the endpoint's fault (noteSubscribeFailure).
func TestWSSubscribe_StopsAtTheRelayRetryLimit(t *testing.T) {
	t.Run("dial refusals", func(t *testing.T) {
		manager, nodes := newWSFailoverManager(t, nil)
		manager.relayRetryLimit = func() int { return 1 }
		nodes.primary1.setRefusing(true)
		nodes.primary2.setRefusing(true)

		require.Error(t, wsSubscribeLogs(t, manager, "ws-1", "0x01"), "the retry was spent on the second primary")
		require.Equal(t, int32(1), nodes.primary1.refusedDials.Load(), "the first primary is asked once")
		require.Equal(t, int32(1), nodes.primary2.refusedDials.Load(), "the second primary is the one retry")
		require.Zero(t, subscribesSeen(nodes.backup), "the backup is past the limit")
		require.Zero(t, nodes.backup.liveSubscriptions())
	})

	t.Run("a retryable refusal every node gives", func(t *testing.T) {
		optimizer := &chargingOptimizer{charged: map[string]int{}}
		manager, nodes := newWSFailoverManager(t, optimizer)
		manager.relayRetryLimit = func() int { return 1 }
		refusal := rpcclient.JsonError{Code: -32601, Message: `no "typo" subscription in eth namespace`}
		require.False(t, common.ClassifyNodeErrorForRetry(common.GetChainFamilyOrDefault(wsFailoverChainID), common.TransportJsonRPC, refusal.Code, refusal.Message).IsNonRetryable,
			"precondition: the registry rates the refusal retryable, so it does not end the walk on its own")
		for _, node := range []*mockSubscriptionServer{nodes.primary1, nodes.primary2, nodes.backup} {
			node.subscribeRefusal.Store(&refusal)
		}

		require.Error(t, wsSubscribeLogs(t, manager, "ws-1", "0x01"))
		require.Equal(t, 1, subscribesSeen(nodes.primary1))
		require.Equal(t, 1, subscribesSeen(nodes.primary2))
		require.Zero(t, subscribesSeen(nodes.backup), "the backup is past the limit")
		require.Empty(t, optimizer.failures(), "the refusal is not the endpoint's fault: no endpoint is charged")
	})
}

func TestGRPCSubscribe_StopsAtTheRelayRetryLimit(t *testing.T) {
	refusing1, refusing2 := startRefusingGRPCEndpoint(t), startRefusingGRPCEndpoint(t)
	backup := startRestoreUpstream(t)
	// The walk's last attempt, the one retry, waits for the second primary for the whole dial limit,
	// and gRPC dials a node that refused again after about a second. One dial there needs a limit
	// shorter than that, and no node in this test has to become READY.
	config := DefaultGRPCStreamingConfig()
	config.ConnectionTimeout = 250 * time.Millisecond
	manager := newGRPCFailoverManagerWithConfig(t, []string{refusing1.addr, refusing2.addr}, []string{backup.addr}, config)
	manager.relayRetryLimit = func() int { return 1 }

	require.Equal(t, 1, grpcOpenFailoverSubscribes(t, manager, 1), "the retry was spent on the second primary")
	require.Equal(t, int32(1), refusing1.dials.Load(), "the first primary is asked once")
	require.Equal(t, int32(1), refusing2.dials.Load(), "the second primary is the one retry")
	require.Zero(t, backup.totalOpened(), "the backup is past the limit")
}

// A subscribe whose params are a write, the client's signed transaction (Substrate's
// author_submitAndWatchExtrinsic, a stateful method in the spec), is sent to one node: once an
// attempt may have reached it, asking another would submit the transaction a second time. A
// relay of a write is not retried for the same reason (relaypolicy's stateful guard), and a
// dropped write subscription is never restored (MAG-5331). Only an attempt that sent nothing, a
// connection the node refused, lets a write move on to the next endpoint.
func TestWSSubscribe_AWriteIsSentToOneNode(t *testing.T) {
	internalError := rpcclient.JsonError{Code: -32603, Message: "Internal error"}
	alreadyImported := rpcclient.JsonError{Code: 1013, Message: "Transaction Already Imported"}
	verdict := common.ClassifyNodeErrorForRetry(common.GetChainFamilyOrDefault(wsFailoverChainID), common.TransportJsonRPC, internalError.Code, internalError.Message)
	require.False(t, verdict.IsNonRetryable, "precondition: a read would be tried on the next endpoint after this answer")

	submit := func(t *testing.T, manager *DirectWSSubscriptionManager) error {
		t.Helper()
		params := []interface{}{"0x2d0284d43593c715fdd31c61141abd04a99fd6822c8558854ccde39a5684e7a56da27d01"}
		body, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "method": "author_submitAndWatchExtrinsic", "params": params, "id": 1})
		require.NoError(t, err)
		msg := &mockWSProtocolMessageWithRawData{
			mockWSProtocolMessage: mockWSProtocolMessage{method: "author_submitAndWatchExtrinsic", params: params, stateful: true},
			rawData:               body,
		}
		ctx, disconnect := context.WithCancel(context.Background())
		t.Cleanup(disconnect)
		_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-write", nil)
		return err
	}
	submitsSeen := func(node *mockSubscriptionServer) int {
		seen := 0
		for _, method := range node.ObservedMethods() {
			if method == "author_submitAndWatchExtrinsic" {
				seen++
			}
		}
		return seen
	}

	t.Run("the first node answers with an error another node might not give", func(t *testing.T) {
		manager, nodes := newWSFailoverManager(t, nil)
		nodes.primary1.subscribeRefusal.Store(&internalError)

		err := submit(t, manager)
		var answer *rpcclient.JsonError
		require.ErrorAs(t, err, &answer, "the client gets the node's answer")
		require.Equal(t, internalError, *answer)
		require.Equal(t, 1, submitsSeen(nodes.primary1))
		require.Zero(t, submitsSeen(nodes.primary2)+submitsSeen(nodes.backup), "the transaction reaches no other node")
	})

	t.Run("the first node reads it and drops the connection", func(t *testing.T) {
		manager, nodes := newWSFailoverManager(t, nil)
		nodes.primary1.dropSubscribes.Store(true)

		require.Error(t, submit(t, manager))
		require.Equal(t, 1, submitsSeen(nodes.primary1))
		require.Zero(t, submitsSeen(nodes.primary2)+submitsSeen(nodes.backup), "the transaction reaches no other node")
	})

	t.Run("the first node drops it, and the others would say it is already imported", func(t *testing.T) {
		manager, nodes := newWSFailoverManager(t, nil)
		nodes.primary1.dropSubscribes.Store(true)
		nodes.primary2.subscribeRefusal.Store(&alreadyImported)
		nodes.backup.subscribeRefusal.Store(&alreadyImported)

		err := submit(t, manager)
		require.Error(t, err)
		var answer *rpcclient.JsonError
		require.False(t, errors.As(err, &answer), "the client gets the first node's dropped connection, not another node's answer: %v", err)
		require.Zero(t, submitsSeen(nodes.primary2)+submitsSeen(nodes.backup), "the transaction reaches no other node")
	})

	t.Run("control: a node that refused the connection was sent nothing, so the next one takes it", func(t *testing.T) {
		manager, nodes := newWSFailoverManager(t, nil)
		nodes.primary1.setRefusing(true)

		require.NoError(t, submit(t, manager))
		require.Equal(t, int32(1), nodes.primary1.refusedDials.Load())
		require.Zero(t, submitsSeen(nodes.primary1))
		require.Equal(t, 1, submitsSeen(nodes.primary2), "the second primary takes the write")
		require.Zero(t, submitsSeen(nodes.backup))
	})
}

// With the default retry limit, a refusal every node gives that the registry rates retryable is
// asked of every node on a chain with two primaries and one backup: the limit is the relay's (Omer
// on MAG-4730), and the default of 3 reaches up to four endpoints. None is charged: the refusal is
// not the endpoint's fault (noteSubscribeFailure).
func TestWSSubscribe_TheDefaultLimitAsksEveryNodeOfTwoPrimariesAndABackup(t *testing.T) {
	require.GreaterOrEqual(t, relaycore.RelayRetryLimit, 2, "precondition: the default limit reaches the third node")
	optimizer := &chargingOptimizer{charged: map[string]int{}}
	manager, nodes := newWSFailoverManager(t, optimizer) // relayRetryLimit nil: the flag's value
	refusal := rpcclient.JsonError{Code: -32601, Message: `no "typo" subscription in eth namespace`}
	for _, node := range []*mockSubscriptionServer{nodes.primary1, nodes.primary2, nodes.backup} {
		node.subscribeRefusal.Store(&refusal)
	}

	require.Error(t, wsSubscribeLogs(t, manager, "ws-1", "0x01"))
	require.Equal(t, 1, subscribesSeen(nodes.primary1))
	require.Equal(t, 1, subscribesSeen(nodes.primary2))
	require.Equal(t, 1, subscribesSeen(nodes.backup), "the backup is within the default limit")
	require.Empty(t, optimizer.failures(), "the refusal is not the endpoint's fault: no endpoint is charged")
}

// A subscribe rpcclient cannot build is refused before an endpoint is selected: no node is
// dialed, asked or charged. It used to go to the first endpoint, fail there before anything was
// sent, and be tried and charged on every endpoint the walk could reach.
func TestWSSubscribe_ASubscribeThatCannotBeBuiltReachesNoNode(t *testing.T) {
	optimizer := &chargingOptimizer{charged: map[string]int{}}
	manager, nodes := newWSFailoverManager(t, optimizer)
	params := map[string]interface{}{"address": "0x01"} // an object, but no "query" names the subscription
	body, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "method": "eth_subscribe", "params": params, "id": 1})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: params},
		rawData:               body,
	}
	ctx, disconnect := context.WithCancel(context.Background())
	t.Cleanup(disconnect)

	_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-1", nil)
	require.ErrorContains(t, err, "cannot be built")
	for _, node := range []*mockSubscriptionServer{nodes.primary1, nodes.primary2, nodes.backup} {
		require.Zero(t, node.acceptedDials.Load(), "no node is dialed")
	}
	require.Empty(t, optimizer.failures(), "no node is charged")
}

// subscribeParamsError refuses exactly the params rpcclient.Subscribe refuses before sending
// anything, so the up-front check neither lets through a subscribe that fails on every endpoint
// nor turns away one rpcclient would send.
func TestSubscribeParamsError_AgreesWithRPCClient(t *testing.T) {
	node := newMockSubscriptionServer()
	node.messageInterval = time.Hour
	t.Cleanup(node.Close)
	client, err := rpcclient.DialWebsocket(context.Background(), node.URL(), nil)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	refused := 0
	for _, params := range []string{`["newHeads"]`, `[]`, `null`, `{"query":"tm.event='NewBlock'"}`, `{"address":"0x01"}`, `{"query":5}`, `"newHeads"`, `5`, `true`} {
		t.Run(params, func(t *testing.T) {
			var value interface{}
			require.NoError(t, json.Unmarshal([]byte(params), &value))
			before := len(node.ObservedMethods())
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _, subscribeErr := client.Subscribe(ctx, nil, "eth_subscribe", make(chan *rpcclient.JsonrpcMessage, 1), value)
			refusedUnsent := subscribeErr != nil && len(node.ObservedMethods()) == before
			if refusedUnsent {
				refused++
			}
			require.Equal(t, refusedUnsent, subscribeParamsError([]byte(params)) != nil, "rpcclient: %v", subscribeErr)
		})
	}
	require.Positive(t, refused, "the table holds params rpcclient refuses")
}

// A client that leaves while the walk is out ends it: the next endpoint is not asked, and so
// not charged with a failure it did not cause.
func TestSubscribeWithFailover_EndsWhenTheClientLeavesMidWalk(t *testing.T) {
	withFreshRelayHoldoff(t)
	primary := []*common.NodeUrl{{Url: "wss://primary-1"}, {Url: "wss://primary-2"}}
	endpoints := newSubscriptionEndpoints("test", "no endpoints", wsFailoverChainID, primary, nil, nil)
	ctx, leave := context.WithCancel(context.Background())
	defer leave()

	var asked []string
	_, err := endpoints.subscribeWithFailover(ctx, "client-1", "", primary[0], false, func(_ context.Context, endpoint *common.NodeUrl) error {
		asked = append(asked, endpoint.Url)
		leave() // the client goes away while this attempt is out
		return errors.New("websocket: bad handshake (HTTP status 503 Service Unavailable)")
	})
	require.Error(t, err)
	require.Equal(t, []string{primary[0].Url}, asked, "the second primary is not asked")
}

// countingGRPCNode is a gRPC node that counts the connections it accepts: one per dial from a
// router's pool, so one per subscribe attempt that reached it. With streams set it opens every
// stream and holds it until the router ends it; without, it serves nothing, reflection included.
type countingGRPCNode struct {
	addr     string
	accepted atomic.Int32
}

type countingListener struct {
	net.Listener
	node *countingGRPCNode
}

func (l countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.node.accepted.Add(1)
	}
	return conn, err
}

func startCountingGRPCNode(t *testing.T, streams bool) *countingGRPCNode {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	node := &countingGRPCNode{addr: listener.Addr().String()}
	var options []grpc.ServerOption
	if streams {
		options = append(options, grpc.ForceServerCodec(grpcproxy.RawBytesCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			<-stream.Context().Done()
			return nil
		}))
	}
	server := grpc.NewServer(options...)
	go func() { _ = server.Serve(countingListener{Listener: listener, node: node}) }()
	t.Cleanup(server.Stop)
	return node
}

// A request's own fault ends the walk at the first node (MAG-4730): JSON the method's input message
// does not read, a binary request it does not decode, or a method the node does not describe as
// server-streaming. The client is told each is its to fix, and every node would answer the same
// request the same way, so the next node would only be dialed and charged for nothing. Two
// primaries and a backup at the default limit: a walk that went on would reach all three.
func TestGRPCSubscribe_ARequestFaultReachesOneNode(t *testing.T) {
	require.GreaterOrEqual(t, relaycore.RelayRetryLimit, 2, "precondition: at the default limit a walk can reach all three nodes")
	for _, tc := range []struct {
		name  string
		body  []byte
		unary bool
		fault error
	}{
		{"JSON the input message does not read", []byte(`{"host":5}`), false, chainlib.ErrSubscriptionRequestNotValidJSON},
		{"a binary request the input message does not decode", []byte{0x08, 0x01}, false, chainlib.ErrSubscriptionRequestDoesNotDecode},
		{"a method the node does not describe as server-streaming", []byte(`{"host":"g"}`), true, chainlib.ErrSubscriptionMethodNotServerStreaming},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary1, primary2, backup := startCountingGRPCNode(t, true), startCountingGRPCNode(t, true), startCountingGRPCNode(t, true)
			manager := newGRPCFailoverManager(t, []string{primary1.addr, primary2.addr}, []string{backup.addr})
			if tc.unary {
				manager.lock.RLock()
				for _, pool := range manager.upstreamPools {
					pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", unaryMethodDescriptor(t))
				}
				manager.lock.RUnlock()
			}

			_, _, err := manager.StartSubscription(context.Background(), newGrpcSubscriptionMessageWithRequest(t, tc.body), "dapp", "1.1.1.1", "conn-1", nil)
			require.ErrorIs(t, err, tc.fault)
			require.Equal(t, [3]int32{1, 0, 0}, [3]int32{primary1.accepted.Load(), primary2.accepted.Load(), backup.accepted.Load()},
				"[first primary, second primary, backup]: only the first node is asked")
		})
	}
}

// A gRPC subscribe the spec marks stateful is a write, sent to one node as on WebSocket: once an
// attempt may have reached its node, the walk ends (MAG-4730). Here each node gives the router a
// connection and serves no reflection, so the attempt fails asking for the method's definition.
// A subscribe that is not a write moves on to the next node.
func TestGRPCSubscribe_AWriteIsSentToOneNode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		category spectypes.SpecCategory
		asked    [2]int32
	}{
		{"a write ends at the first node", spectypes.SpecCategory{HangingApi: true, Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}, [2]int32{1, 0}},
		{"control: a subscribe that is not a write moves on", spectypes.SpecCategory{HangingApi: true}, [2]int32{1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := startCountingGRPCNode(t, false), startCountingGRPCNode(t, false)
			manager, _ := newUnseededGRPCFailoverManager(t, []string{first.addr, second.addr}, nil)

			_, _, err := manager.StartSubscription(context.Background(), newGrpcSubscriptionMessageWithCategory(t, []byte(`{"host":"g"}`), tc.category), "dapp", "1.1.1.1", "conn-1", nil)
			require.Error(t, err)
			require.Equal(t, tc.asked, [2]int32{first.accepted.Load(), second.accepted.Load()}, "[first node, second node]")
		})
	}
}

// The warning for an attempt the walk moved past carries the request's GUID (MAG-4730). relay_end
// keeps only the last attempt, and its docs send a reader to this warning for the earlier ones;
// the GUID ties the warning to the request's event and to the client's error.
func TestSubscribeWithFailover_TheWarningForAnEarlierAttemptCarriesTheGUID(t *testing.T) {
	utils.EnableDebugLogBuffer(10000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	withFreshRelayHoldoff(t)
	primary := []*common.NodeUrl{{Url: "wss://primary-1"}, {Url: "wss://primary-2"}}
	endpoints := newSubscriptionEndpoints("test", "no endpoints", wsFailoverChainID, primary, nil, nil)
	ctx := utils.WithUniqueIdentifier(context.Background(), 424242)

	_, err := endpoints.subscribeWithFailover(ctx, "client-1", "", primary[0], false, func(_ context.Context, endpoint *common.NodeUrl) error {
		if endpoint.Url == primary[0].Url {
			return fmt.Errorf("failed to get WebSocket connection: %w", errors.New("websocket: bad handshake (HTTP status 503 Service Unavailable)"))
		}
		return nil
	})
	require.NoError(t, err)
	var warned bool
	for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 10000) {
		if line := string(record); strings.Contains(line, "subscribe failed on an endpoint, trying the next") {
			require.Regexp(t, `"GUID":"?424242"?[,}]`, line)
			warned = true
		}
	}
	require.True(t, warned, "the walk warns about the attempt it moved past")
}

// A node that refuses the connection costs a new gRPC subscription one connection attempt, not the
// connect timeout (MAG-4730). The walk's dial gives up on the failed attempt, so with the
// production timeout of 30 s a client whose deadline is 5 s is still served by the backup after
// two refusing primaries: one with nothing listening, one that closes the connection before the
// handshake. Waiting the timeout out, the walk spent the client's deadline on the first primary and
// never reached the backup.
func TestGRPCSubscribe_ARefusingNodeCostsOneConnectionAttempt(t *testing.T) {
	config := DefaultGRPCStreamingConfig()
	require.Equal(t, 30*time.Second, config.ConnectionTimeout, "premise: the production connect timeout")
	closing, backup := startRefusingGRPCEndpoint(t), startRestoreUpstream(t)
	manager := newGRPCFailoverManagerWithConfig(t, []string{"127.0.0.1:" + closedPort(t), closing.addr}, []string{backup.addr}, config)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()

	_, _, err := manager.StartSubscription(ctx, newGrpcSubscriptionMessageWithRequest(t, []byte(`{"host":"h"}`)), "dapp", "1.1.1.1", "conn-1", nil)
	require.NoError(t, err, "the backup serves within the client's deadline")
	require.Less(t, time.Since(start), 2*time.Second, "each refusing primary cost one attempt")
	require.Equal(t, int32(1), closing.dials.Load(), "the closing primary is dialed once")
	require.Eventually(t, func() bool { return backup.totalOpened() == 1 }, 5*time.Second, 10*time.Millisecond, "the backup opens the stream")
}

// newGRPCFailoverManagerWithConfig is newGRPCFailoverManager with config, the method descriptor
// seeded into each endpoint's cache.
func newGRPCFailoverManagerWithConfig(t *testing.T, primary, backup []string, config *GRPCStreamingConfig) *DirectGRPCSubscriptionManager {
	t.Helper()
	manager, endpoints := newUnseededGRPCFailoverManagerWithConfig(t, primary, backup, config)
	for _, endpoint := range endpoints {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store("grpc.reflection.v1.ServerReflection.ServerReflectionInfo", streamingMethodDescriptor(t))
	}
	return manager
}

// startComingBackStreamNode is a gRPC node that is down until its listener's up is set, then holds
// every stream open until the router ends it. opened counts the streams it opened.
func startComingBackStreamNode(t *testing.T) (node *comingBackListener, addr string, opened *atomic.Int32) {
	t.Helper()
	opened = &atomic.Int32{}
	node, nodeURL := startComingBackNode(t, grpc.ForceServerCodec(grpcproxy.RawBytesCodec{}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		opened.Add(1)
		<-stream.Context().Done()
		return nil
	}))
	return node, strings.TrimPrefix(nodeURL.Url, "grpc://"), opened
}

// The walk's last attempt waits for its node as a subscribe with one attempt always did (MAG-4730):
// a node that is down for a moment and back within the connect timeout takes the subscription.
// Only an attempt with another endpoint left to try gives up on a refused connection. That holds
// for the only endpoint, for the last one after another refused, and for every attempt when the
// retry limit allows none after the first.
func TestGRPCSubscribe_TheLastAttemptWaitsForANodeThatComesBack(t *testing.T) {
	config := DefaultGRPCStreamingConfig()
	config.ConnectionTimeout = 10 * time.Second
	subscribe := func(t *testing.T, manager *DirectGRPCSubscriptionManager) error {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		_, _, err := manager.StartSubscription(ctx, newGrpcSubscriptionMessageWithRequest(t, []byte(`{"host":"h"}`)), "dapp", "1.1.1.1", "conn-1", nil)
		return err
	}

	t.Run("the only endpoint", func(t *testing.T) {
		node, addr, opened := startComingBackStreamNode(t)
		manager := newGRPCFailoverManagerWithConfig(t, []string{addr}, nil, config)
		time.AfterFunc(300*time.Millisecond, func() { node.up.Store(true) })

		require.NoError(t, subscribe(t, manager), "the node came back within the connect timeout")
		require.Positive(t, node.refused.Load(), "premise: an attempt failed before the node came back")
		require.Eventually(t, func() bool { return opened.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("the last endpoint, after one that refused", func(t *testing.T) {
		node, addr, opened := startComingBackStreamNode(t)
		manager := newGRPCFailoverManagerWithConfig(t, []string{"127.0.0.1:" + closedPort(t), addr}, nil, config)
		time.AfterFunc(300*time.Millisecond, func() { node.up.Store(true) })

		require.NoError(t, subscribe(t, manager), "the first primary gave way at once, and the second came back")
		require.Positive(t, node.refused.Load(), "premise: an attempt failed before the node came back")
		require.Eventually(t, func() bool { return opened.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("a retry limit of 0: the one attempt is the last", func(t *testing.T) {
		node, addr, opened := startComingBackStreamNode(t)
		other := startRestoreUpstream(t)
		manager := newGRPCFailoverManagerWithConfig(t, []string{addr, other.addr}, nil, config)
		manager.relayRetryLimit = func() int { return 0 }
		time.AfterFunc(300*time.Millisecond, func() { node.up.Store(true) })

		require.NoError(t, subscribe(t, manager), "the first primary came back within the connect timeout")
		require.Eventually(t, func() bool { return opened.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
		require.Zero(t, other.totalOpened(), "no retry: the second primary is never asked")
	})
}

// A node that answers the WebSocket upgrade with 429 is rate limited, not failed: the client's
// affinity to it stays, as after a JSON-RPC 429 (MAG-4730). The walk moves on past it all the same.
func TestWSSubscribe_AnUpgradeRateLimitKeepsTheAffinity(t *testing.T) {
	limited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
	}))
	t.Cleanup(limited.Close)
	limitedURL := "ws" + strings.TrimPrefix(limited.URL, "http")
	node := newMockSubscriptionServer()
	node.messageInterval = time.Hour
	t.Cleanup(node.Close)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", wsFailoverChainID, "jsonrpc",
		[]*common.NodeUrl{{Url: limitedURL}, {Url: node.URL()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	manager.relayRetryLimit = func() int { return 0 } // one attempt: the walk ends on the 429
	key := manager.CreateWebSocketConnectionUniqueKey("dapp", "10.0.0.1", "ws-1")
	manager.stickyStore.Set(key, &routersession.StickySession{Provider: limitedURL})

	err := wsSubscribeLogs(t, manager, "ws-1", "0x01")
	require.ErrorIs(t, err, common.StatusCodeError429, "premise: the upgrade was answered 429")
	affinity, kept := manager.stickyStore.Get(key)
	require.True(t, kept, "a rate limit is not the endpoint's failure")
	require.Equal(t, limitedURL, affinity.Provider)
}

// A url in rotation that refuses a subscription for room answers it itself: the walk does not hand
// the subscription to a url out of rotation, which selection places after a url in rotation that
// would refuse it. A CometBFT node at its subscriber limit is such a url once it said so; a full
// XRP Ledger pool is the other (TestXRPLSubscription_AFullURLInRotationComesBeforeOneOutOfRotation).
func TestWSSubscribe_AURLInRotationAtItsSubscriberLimitIsNotPassedForOneOutOfRotation(t *testing.T) {
	withFreshRelayHoldoff(t)
	full := newMockSubscriptionServer()
	full.messageInterval = time.Hour
	t.Cleanup(full.Close)
	full.rejectSubscribes.Store(true)
	refusal := map[string]interface{}{"code": -32603, "message": "Internal error", "data": "max_subscription_clients 100 reached"}
	full.rejectWith.Store(&refusal)
	switchedOff := newCometBFTWSNode(t)
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "tendermintrpc", "COSMOSHUB", "tendermintrpc",
		[]*common.NodeUrl{{Url: full.URL()}, {Url: switchedOff.url()}}, nil, nil, nil)
	t.Cleanup(manager.Close)
	manager.SetURLLendRank(func(url string) int {
		if url == switchedOff.url() {
			return inRotationRank + 2
		}
		return inRotationRank
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	_, _, err := manager.StartSubscription(ctx, tendermintSubscribe("tm.event='NewBlock'"), "dapp", "1.1.1.1", "client-a", nil)
	require.Error(t, err, "the url in rotation answers the subscription itself")
	require.True(t, manager.subscriptionHoldoffs().HeldOff(full.URL(), full.URL()), "precondition: the url said it is at its subscriber limit")
	require.Zero(t, switchedOff.subscribeCount("tm.event='NewBlock'"), "the url out of rotation is not given the subscription")

	// Control: a refusal that is not for room still moves the walk on to the last chance.
	notOffered := map[string]interface{}{"code": -32601, "message": "Method not found"}
	full.rejectWith.Store(&notOffered)
	manager.subscriptionHoldoffs().RecordAnswer(full.URL(), full.URL())
	_, _, err = manager.StartSubscription(ctx, tendermintSubscribe("tm.event='Tx'"), "dapp", "1.1.1.1", "client-b", nil)
	require.NoError(t, err, "a method the node does not offer is not a refusal for room: the last chance takes the subscription")
	require.Equal(t, 1, switchedOff.subscribeCount("tm.event='Tx'"))
}

// The walk reads a node's refusal in the chain's scope (common.ChainScopeOf), as the WebSocket
// manager reads it to score the endpoint (subscribeRefusalVerdict). On a chain of another family
// whose spec serves EVM JSON-RPC, as Sei's does, the EVM software's rows are read: its "already
// known" is a duplicate there and nowhere else. A -32000 no row reads is unknown in every scope since
// MAG-5248 item 2, so the walk keeps the affinity, as the score charges nothing.
func TestSubscribeWithFailover_ReadsARefusalInTheChainsScope(t *testing.T) {
	evmJSONRPCTestParsers(t) // registers COSMOSEVM: the Cosmos SDK family, serving EVM JSON-RPC
	known := common.ClassifyErrorIn(nil, common.ChainScopeOf("COSMOSEVM"), common.TransportJsonRPC, -32000, "already known")
	require.Same(t, common.RouterErrorChainTxAlreadyKnown, known, "precondition: the chain's scope reads the EVM software's rows")
	refusal := &rpcclient.JsonError{Code: -32000, Message: "subscription failed"}
	err := fmt.Errorf("failed to create upstream subscription: upstream rejected subscribe: %w", refusal)
	scored := common.ClassifyErrorIn(nil, common.ChainScopeOf("COSMOSEVM"), common.TransportJsonRPC, refusal.Code, refusal.Message)
	require.False(t, scored.EndpointAtFault(), "precondition: no row reads the refusal, %s", scored.Name)

	endpoints := newSubscriptionEndpoints("test", "no endpoints", "COSMOSEVM", nil, nil, nil)
	require.False(t, endpoints.endpointFailed(err), "the walk keeps the affinity of an endpoint the score does not charge")
	require.False(t, endpoints.everyEndpointWouldRefuse(err), "an unknown refusal is the node's own: another endpoint may serve")
}
