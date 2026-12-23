package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

func TestReadFaultHolder_HoldsUntilAnswered(t *testing.T) {
	holder := &readFaultHolder{}
	var strikes int
	strike := func() { strikes++ }

	require.True(t, holder.hold("provider-a", strike), "before an answer, a fault is held")
	require.True(t, holder.hold("provider-a", strike))
	require.Zero(t, strikes, "a held fault does not count")

	holder.answer("provider-b")
	require.Equal(t, 2, strikes, "a different provider's answer applies every held fault")
	holder.answer("provider-b")
	require.Equal(t, 2, strikes, "each held fault counts once")

	require.False(t, holder.hold("provider-a", strike), "after a different provider's answer, a fault is not held: the caller counts it at once")
	require.Equal(t, 2, strikes)
}

// A held fault counts once a different provider answers the same request. An answer from another
// url of the same provider is no such answer: that provider's faults stay held, and count only when
// a different provider answers.
func TestReadFaultHolder_SameProviderAnswerSettlesNothing(t *testing.T) {
	holder := &readFaultHolder{}
	var strikesA, strikesB int
	strikeA := func() { strikesA++ }
	strikeB := func() { strikesB++ }

	require.True(t, holder.hold("provider-a", strikeA))
	holder.answer("provider-a")
	require.Zero(t, strikesA, "another url of the same provider answering settles none of its faults")
	require.True(t, holder.hold("provider-a", strikeA), "a later fault of the provider that answered is held too")
	require.False(t, holder.hold("provider-b", strikeB), "a different provider's fault after the answer counts at once")
	require.False(t, holder.onlyHeldFaults(), "the request has an answer")

	holder.answer("provider-a")
	require.Zero(t, strikesA, "nor does it settle them when it answers again")

	holder.answer("provider-b")
	require.Equal(t, 2, strikesA, "a different provider's answer applies the provider's held faults, each once")
	require.False(t, holder.hold("provider-a", strikeA), "once two providers answered, every fault counts at once")
	require.False(t, holder.hold("provider-b", strikeB))
	require.Zero(t, strikesB, "hold never applies a strike itself")

	holder.answer("provider-c")
	require.Equal(t, 2, strikesA, "a third answer applies nothing twice")
}

// The faults of several providers held together: each answer settles the faults of the providers
// other than its own.
func TestReadFaultHolder_AnswerSettlesOtherProvidersOnly(t *testing.T) {
	holder := &readFaultHolder{}
	struck := map[string]int{}
	for _, provider := range []string{"provider-a", "provider-b", "provider-a"} {
		require.True(t, holder.hold(provider, func() { struck[provider]++ }))
	}

	holder.answer("provider-b")
	require.Equal(t, map[string]int{"provider-a": 2}, struck, "provider-b's answer settles provider-a's faults, not its own")

	holder.answer("provider-c")
	require.Equal(t, map[string]int{"provider-a": 2, "provider-b": 1}, struck, "a different provider's answer settles provider-b's")
}

func TestReadFaultHolder_NoHolderHoldsNothing(t *testing.T) {
	var holder *readFaultHolder
	require.False(t, holder.hold("provider-a", func() { t.Fatal("hold must not apply the strike itself") }))
	holder.answer("provider-b")
	require.Nil(t, readFaultHolderOf(context.Background()), "a context without a holder has none")
	require.NotNil(t, readFaultHolderOf(withReadFaultHolder(context.Background())))
}

// A fault whose provider is not named is not held, and an answer whose provider is not named
// settles nothing.
func TestReadFaultHolder_UnnamedProvider(t *testing.T) {
	holder := &readFaultHolder{}
	require.False(t, holder.hold("", func() { t.Fatal("hold must not apply the strike itself") }), "the caller counts it at once")

	var strikes int
	require.True(t, holder.hold("provider-a", func() { strikes++ }))
	holder.answer("")
	require.Zero(t, strikes)
	require.True(t, holder.onlyHeldFaults(), "the request is still unanswered")
}

// Holds and answers race between a request's attempts (hedges, retries): every fault is counted
// exactly once if a different provider answers the request, held or not.
func TestReadFaultHolder_ConcurrentAttemptsCountEachFaultOnce(t *testing.T) {
	holder := &readFaultHolder{}
	var strikes atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !holder.hold("provider-a", func() { strikes.Add(1) }) {
				strikes.Add(1)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		holder.answer("provider-b")
	}()
	wg.Wait()
	require.Equal(t, int64(50), strikes.Load())
}

// newReadFaultTestServer wires two GraphQL upstreams, a primary and a backup, through the real relay
// path, and returns their endpoints, whose counters --bench-after reads. The chain is SUI, whose
// replies Sui's rows read.
func newReadFaultTestServer(t *testing.T, primary, backup refusalReply) (*RPCSmartRouterServer, [2]*routersession.Endpoint) {
	t.Helper()
	return newReadFaultTestServerOn(t, "SUI", newGatewayTestGraphQLParser(t), primary, backup)
}

// newReadFaultTestServerOn is newReadFaultTestServer on the chain chainID, read by chainParser.
func newReadFaultTestServerOn(t *testing.T, chainID string, chainParser chainlib.ChainParser, primary, backup refusalReply) (*RPCSmartRouterServer, [2]*routersession.Endpoint) {
	t.Helper()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceGraphQL}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID)
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())

	var endpoints [2]*routersession.Endpoint
	tiers := []map[uint64]*routersession.ConsumerSessionsWithProvider{{}, {}}
	for i, reply := range []refusalReply{primary, backup} {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL + "/graphql"}, 5, "")
		require.NoError(t, err)
		endpoints[i] = &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider([]string{"primary", "backup"}[i], []*routersession.Endpoint{endpoints[i]}, 100000, 1, 1)
		provider.StaticProvider = true
		tiers[i][uint64(i)] = provider
	}
	require.NoError(t, csm.UpdateAllProviders(1, tiers[0], tiers[1]))
	return &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}, endpoints
}

// TestGraphQLRead_AFaultEveryProviderGivesBenchesNone (MAG-5417): when every provider answers a read
// with a fault inside a GraphQL errors list, no provider answered it, so none is counted toward
// --bench-after, however many such reads arrive. Before, each provider took one count per read
// and every provider of the chain was benched after --bench-after reads.
func TestGraphQLRead_AFaultEveryProviderGivesBenchesNone(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	benchAfter(t, threshold)

	faults := []struct {
		name  string
		reply refusalReply
	}{
		{"INTERNAL_SERVER_ERROR inside a 200", refusalReply{http.StatusOK, `{"data":null,"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`}},
		{"INTERNAL_SERVER_ERROR under a 500", refusalReply{http.StatusInternalServerError, `{"data":null,"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`}},
		{"REQUEST_TIMEOUT inside a 200", refusalReply{http.StatusOK, `{"data":null,"errors":[{"message":"took too long","extensions":{"code":"REQUEST_TIMEOUT"}}]}`}},
	}
	for _, fault := range faults {
		t.Run(fault.name, func(t *testing.T) {
			server, endpoints := newReadFaultTestServer(t, fault.reply, fault.reply)
			for range 2 * threshold {
				_, _ = sendGatewayTestRequest(t, context.Background(), server.chainParser, server, gatewayTestQuery)
			}
			for i, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
			}
		})
	}
}

// TestGraphQLRead_AFaultAnotherProviderAnswersStillCounts: the same fault from one provider while
// another answers the same read is counted against the first, once per read, and benches it at
// --bench-after, as before. The provider that answered is not counted.
func TestGraphQLRead_AFaultAnotherProviderAnswersStillCounts(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	benchAfter(t, threshold)

	fault := refusalReply{http.StatusOK, `{"data":null,"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`}
	server, endpoints := newReadFaultTestServer(t, fault, refusalReply{http.StatusOK, gatewayPeerAnswer})
	for range 2 * threshold {
		result, err := sendGatewayTestRequest(t, context.Background(), server.chainParser, server, gatewayTestQuery)
		require.NoError(t, err)
		require.JSONEq(t, gatewayPeerAnswer, string(result.Reply.Data), "the caller gets the answer")
	}
	require.False(t, endpoints[0].IsEnabled(), "the provider that failed a read another answered is benched")
	require.True(t, endpoints[1].IsEnabled())
	require.Zero(t, endpoints[1].ConnectionRefusals, "the provider that answered is not counted")
}

// TestGraphQLRead_AFaultOutsideAnErrorsListStillCounts: a fault that is not a GraphQL errors list
// (here a page inside a 200) is counted at once on every provider, as before, answered or not.
func TestGraphQLRead_AFaultOutsideAnErrorsListStillCounts(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	benchAfter(t, threshold)

	page := refusalReply{http.StatusOK, graphQLTestPage}
	server, endpoints := newReadFaultTestServer(t, page, page)
	for range 2 * threshold {
		_, _ = sendGatewayTestRequest(t, context.Background(), server.chainParser, server, gatewayTestQuery)
	}
	for i, endpoint := range endpoints {
		require.False(t, endpoint.IsEnabled(), "endpoint %d answering a page to every read is benched", i)
	}
}

// TestRelayInnerDirect_ReadFaultIsHeldPerRequest drives relayInnerDirect with a request's holder in
// its context. A client read's fault inside a GraphQL errors list is held, and counts when a
// different provider answers the request through the relay path; an answer from
// another url of the same provider settles none of its faults; a fault held before its endpoint's
// health is reset does not count after the reset; a fault that arrives once a different provider
// answered counts at once; and the router's own health check counts at once, holder or not.
func TestRelayInnerDirect_ReadFaultIsHeldPerRequest(t *testing.T) {
	const (
		read  = `{"query":"{ chainIdentifier }"}`
		fault = `{"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`
	)
	chainParser := newGatewayTestGraphQLParser(t)
	relay := func(t *testing.T, ctx context.Context, h *directRelayHarness, routerHealthCheck bool) {
		t.Helper()
		h.rpcss.listenEndpoint = &routersession.RPCEndpoint{ChainID: "SUI", ApiInterface: spectypes.APIInterfaceGraphQL}
		chainMessage, err := chainParser.ParseMsg("", []byte(read), http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		_, err = h.rpcss.relayInnerDirect(ctx, h.session, &common.RelayResult{}, 5*time.Second, 30*time.Second,
			chainMessage, []byte(read), func() bool { return false }, nil, routerHealthCheck)
		require.NoError(t, err, "the provider's reply goes on as the relay's result")
	}

	t.Run("a client read's fault waits for a different provider's answer", func(t *testing.T) {
		benchAfter(t, 1)
		ctx := withReadFaultHolder(context.Background())
		faulty := newDirectRelayHarness(t, http.StatusOK, fault)
		relay(t, ctx, faulty, false)
		require.True(t, faulty.endpoint.IsEnabled(), "held: no answer yet")
		require.Zero(t, faulty.endpoint.ConnectionRefusals)

		answering := newDirectRelayHarness(t, http.StatusOK, gatewayPeerAnswer).ofProvider("another-provider")
		relay(t, ctx, answering, false)
		require.False(t, faulty.endpoint.IsEnabled(), "a different provider's answer counts the held fault")
		require.True(t, answering.endpoint.IsEnabled())
	})

	t.Run("another url of the same provider answering settles none of its faults", func(t *testing.T) {
		benchAfter(t, 1)
		ctx := withReadFaultHolder(context.Background())
		faulty := newDirectRelayHarness(t, http.StatusOK, fault)
		relay(t, ctx, faulty, false)

		sameProvider := newDirectRelayHarness(t, http.StatusOK, gatewayPeerAnswer)
		relay(t, ctx, sameProvider, false)
		require.True(t, faulty.endpoint.IsEnabled(), "still held: only the same provider answered")
		require.Zero(t, faulty.endpoint.ConnectionRefusals)

		relay(t, ctx, newDirectRelayHarness(t, http.StatusOK, gatewayPeerAnswer).ofProvider("another-provider"), false)
		require.False(t, faulty.endpoint.IsEnabled(), "a different provider's answer counts it")
		require.True(t, sameProvider.endpoint.IsEnabled())
	})

	t.Run("a fault held before its endpoint's health is reset does not count after it", func(t *testing.T) {
		benchAfter(t, 1)
		ctx := withReadFaultHolder(context.Background())
		faulty := newDirectRelayHarness(t, http.StatusOK, fault)
		relay(t, ctx, faulty, false)
		// The reset an operator's /debug/reset-endpoint-health applies (ResetEndpointHealth).
		faulty.endpoint.ResetHealth()

		relay(t, ctx, newDirectRelayHarness(t, http.StatusOK, gatewayPeerAnswer).ofProvider("another-provider"), false)
		require.True(t, faulty.endpoint.IsEnabled(), "the reset cleared the fault held before it")
		require.Zero(t, faulty.endpoint.ConnectionRefusals)
	})

	t.Run("a fault held before its endpoint's probe re-enable does not count after it", func(t *testing.T) {
		benchAfter(t, 1)
		ctx := withReadFaultHolder(context.Background())
		faulty := newDirectRelayHarness(t, http.StatusOK, fault)
		relay(t, ctx, faulty, false)
		faulty.endpoint.MarkUnhealthy(routersession.EndpointDisableUnreachable)
		require.False(t, faulty.endpoint.IsEnabled(), "setup: disabled")
		require.True(t, faulty.endpoint.RecordProbeVerdict(time.Now().Add(time.Second), true, 1), "setup: the probe re-enables it")

		relay(t, ctx, newDirectRelayHarness(t, http.StatusOK, gatewayPeerAnswer).ofProvider("another-provider"), false)
		require.True(t, faulty.endpoint.IsEnabled(), "the fault held before the re-enable does not disable it again")
	})

	t.Run("a fault after a different provider answered counts at once", func(t *testing.T) {
		benchAfter(t, 1)
		ctx := withReadFaultHolder(context.Background())
		readFaultHolderOf(ctx).answer("another-provider")
		faulty := newDirectRelayHarness(t, http.StatusOK, fault)
		relay(t, ctx, faulty, false)
		require.False(t, faulty.endpoint.IsEnabled())
	})

	t.Run("the router's health check counts at once, holder or not", func(t *testing.T) {
		benchAfter(t, 1)
		ctx := withReadFaultHolder(context.Background())
		faulty := newDirectRelayHarness(t, http.StatusOK, fault)
		relay(t, ctx, faulty, true)
		require.False(t, faulty.endpoint.IsEnabled())
	})
}

// A read's deciding attempt opens only while the request is unanswered, has had a fault held, and
// has had no failure of another kind, whichever came first.
func TestReadFaultHolder_OnlyHeldFaultsOpensTheDecidingAttempt(t *testing.T) {
	strike := func() {}
	var none *readFaultHolder
	require.False(t, none.onlyHeldFaults(), "no holder")

	holder := &readFaultHolder{}
	require.False(t, holder.onlyHeldFaults(), "nothing held yet")
	holder.hold("provider-a", strike)
	holder.hold("provider-b", strike)
	require.True(t, holder.onlyHeldFaults())
	holder.noteOtherFailure()
	require.False(t, holder.onlyHeldFaults(), "a failure of another kind closes it")
	holder.hold("provider-a", strike)
	require.False(t, holder.onlyHeldFaults(), "and a later held fault does not reopen it")

	otherFirst := &readFaultHolder{}
	otherFirst.noteOtherFailure()
	otherFirst.hold("provider-a", strike)
	require.False(t, otherFirst.onlyHeldFaults(), "a failure of another kind before the held fault")

	answered := &readFaultHolder{}
	answered.hold("provider-a", strike)
	answered.answer("provider-b")
	require.False(t, answered.onlyHeldFaults(), "an answered request")

	answeredBySame := &readFaultHolder{}
	answeredBySame.hold("provider-a", strike)
	answeredBySame.answer("provider-a")
	require.False(t, answeredBySame.onlyHeldFaults(), "a request another url of the faulty provider answered is answered too")
}

// holdReadFault marks the attempt held when the request's holder holds its fault, and only then.
func TestHoldReadFault_MarksTheAttempt(t *testing.T) {
	ctx := withReadFaultHolder(context.Background())
	var held atomic.Bool
	require.True(t, holdReadFault(withAttemptHeldMark(ctx, &held), "provider-a", func() {}))
	require.True(t, held.Load())

	readFaultHolderOf(ctx).answer("provider-b")
	var notHeld atomic.Bool
	require.False(t, holdReadFault(withAttemptHeldMark(ctx, &notHeld), "provider-a", func() {}), "after a different provider's answer nothing of provider-a is held")
	require.False(t, notHeld.Load())

	var noHolder atomic.Bool
	require.False(t, holdReadFault(withAttemptHeldMark(context.Background(), &noHolder), "provider-a", func() {}))
	require.False(t, noHolder.Load())
}

// A read's deciding attempt runs detached from the read: the read's cancel does not end it, its
// values carry over, and the router's end does end it.
func TestDecidingAttemptContext(t *testing.T) {
	type valueKey struct{}
	serveCtx, stopServing := context.WithCancel(context.Background())
	rpcss := &RPCSmartRouterServer{serveCtx: serveCtx}
	readCtx, endRead := context.WithCancel(context.WithValue(withReadFaultHolder(context.Background()), valueKey{}, "guid"))

	attemptCtx, cancel := rpcss.decidingAttemptContext(readCtx)
	defer cancel()
	endRead()
	require.NoError(t, attemptCtx.Err(), "the read's end does not end its deciding attempt")
	require.Equal(t, "guid", attemptCtx.Value(valueKey{}), "the read's values carry over")
	require.NotNil(t, readFaultHolderOf(attemptCtx), "so does its holder, which the attempt's outcome settles")

	stopServing()
	require.Eventually(t, func() bool { return attemptCtx.Err() != nil }, time.Second, time.Millisecond, "the router's end ends it")

	withoutServeCtx, cancelIt := (&RPCSmartRouterServer{}).decidingAttemptContext(readCtx)
	require.NoError(t, withoutServeCtx.Err())
	cancelIt()
	require.Error(t, withoutServeCtx.Err(), "its own cancel ends it")
}
