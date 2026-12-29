package rpcsmartrouter

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// stickyClaimsBackend is a cache backend that holds sticky claims in memory: the one cache several
// router pods share. It records the lifetime each claim was asked for, and how often it was called.
type stickyClaimsBackend struct {
	observationlessBackend
	mu        sync.Mutex
	claims    map[string]core.StickyPin
	askedTTLs []time.Duration
	calls     int
}

var _ performance.StickySessionBackend = (*stickyClaimsBackend)(nil)

func (b *stickyClaimsBackend) GetStickySession(_ context.Context, chainID, apiInterface, service, stickyID string) (core.StickyPin, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	pin, found := b.claims[core.StickyKey(chainID, apiInterface, service, stickyID)]
	return pin, found, nil
}

func (b *stickyClaimsBackend) SetStickySessionIfAbsent(_ context.Context, chainID, apiInterface, service, stickyID string, pin core.StickyPin, ttl time.Duration) (core.StickyPin, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	b.askedTTLs = append(b.askedTTLs, ttl)
	key := core.StickyKey(chainID, apiInterface, service, stickyID)
	if held, found := b.claims[key]; found {
		return held, nil
	}
	pin.TimeLeft = ttl
	if b.claims == nil {
		b.claims = map[string]core.StickyPin{}
	}
	b.claims[key] = pin
	pin.Created = true
	return pin, nil
}

// --shared-state is what puts the pods of one router on one claim registry. With it a session one pod
// claimed is adopted by the other, and a claim is asked to live two of the router's epochs. Without it
// the same cache backend is never asked, and each pod keeps its own table (MAG-6868).
func TestWireSharedStickyClaims_TheFlagGivesThePodsOneRegistry(t *testing.T) {
	const epochDuration = 10 * time.Minute
	twoPods := func(t *testing.T, sharedState bool) (podA, podB *routersession.SessionManager, backend *stickyClaimsBackend) {
		t.Helper()
		backend = &stickyClaimsBackend{}
		podA, podB = stickyClaimsTestCSM(t, "ETH1", nil), stickyClaimsTestCSM(t, "ETH1", nil)
		for _, pod := range []*routersession.SessionManager{podA, podB} {
			wireSharedStickyClaims(pod, sharedState, backend, epochDuration)
		}
		stickyRequest(t, podA, "session-1")
		stickyRequest(t, podB, "session-1")
		return podA, podB, backend
	}

	t.Run("with the flag", func(t *testing.T) {
		podA, podB, backend := twoPods(t, true)
		sharedA, a := podA.StickyClaimCounts()
		sharedB, b := podB.StickyClaimCounts()
		require.True(t, sharedA)
		require.True(t, sharedB)
		require.EqualValues(t, 1, a["claimed"], "pod A claimed the session in the registry")
		require.EqualValues(t, 1, b["adopted"], "pod B found pod A's claim there")
		require.Equal(t, []time.Duration{2 * epochDuration}, backend.askedTTLs, "one claim, sized from the epoch duration the registry was wired with")
	})

	t.Run("without the flag", func(t *testing.T) {
		podA, podB, backend := twoPods(t, false)
		for name, pod := range map[string]*routersession.SessionManager{"pod A": podA, "pod B": podB} {
			shared, counts := pod.StickyClaimCounts()
			require.False(t, shared, "%s holds no registry", name)
			require.False(t, pod.SharedStickyRequested(), "%s was never asked for one", name)
			for outcome, count := range counts {
				require.Zero(t, count, "%s resolved no fleet claim: %s", name, outcome)
			}
		}
		require.Zero(t, backend.calls, "the cache backend is there, and no pod asks it for a claim")
	})
}

// The flag reaches the session manager through the real boot path, with the router's own cache and epoch
// duration (MAG-6868).
func TestCreateSmartRouterEndpoint_SharedStateWiresTheClaimRegistry(t *testing.T) {
	for name, sharedState := range map[string]bool{"with the flag": true, "without the flag": false} {
		t.Run(name, func(t *testing.T) {
			backend := &stickyClaimsBackend{}
			rpsr, sessionManager := bootWithSharedState(t, sharedState, backend)
			shared, _ := sessionManager.StickyClaimCounts()
			require.Equal(t, sharedState, shared)

			stickyRequest(t, sessionManager, "session-1")
			if sharedState {
				require.Equal(t, []time.Duration{2 * rpsr.epochTimer.GetEpochDuration()}, backend.askedTTLs)
			} else {
				require.Zero(t, backend.calls)
			}
		})
	}
}

// bootWithSharedState runs the real CreateSmartRouterEndpoint for an ETH1 JSON-RPC endpoint with one
// provider, over the given cache backend, and returns the router and the session manager it built.
func bootWithSharedState(t *testing.T, sharedState bool, cache performance.CacheBackend) (*RPCSmartRouter, *routersession.SessionManager) {
	t.Helper()
	rand.InitRandomSeed()
	// The fake upstream is HTTP only, as the helm chart's --skip-websocket-verification allows.
	prevSkipWS := chainlib.SkipWebsocketVerificationDefault
	chainlib.SkipWebsocketVerificationDefault = true
	t.Cleanup(func() { chainlib.SkipWebsocketVerificationDefault = prevSkipWS })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rpsr := createTestRPCSmartRouter()
	rpsr.reverifyInputs = make(map[string]*chainReverifyInputs)
	endpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc", NetworkAddress: "127.0.0.1:0"}
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	logs, err := metrics.NewRPCLogs(metricsManager, nil, nil)
	require.NoError(t, err)
	options := &rpcSmartRouterStartOptions{
		rpcEndpoints:        []*routersession.RPCEndpoint{endpoint},
		cache:               cache,
		stateShare:          sharedState,
		strategy:            provideroptimizer.StrategyBalanced,
		cmdFlags:            common.CmdFlags{StaticSpecPaths: []string{"../../specs/ethereum.json"}},
		staticProvidersList: []*routersession.RPCStaticProviderEndpoint{fleetTestPrimary("sim-1", "", fleetTestUpstream(t).URL)},
	}
	require.NoError(t, rpsr.CreateSmartRouterEndpoint(ctx, endpoint, make(chan error, 1), &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{},
		map[string]*sync.Mutex{"ETH1": {}}, options, "test-router", logs, nil, metricsManager, nil))
	sessionManager := rpsr.sessionManagers[endpoint.Key()]
	require.NotNil(t, sessionManager)
	return rpsr, sessionManager
}

// A claim lives two epochs, and the store holds none past its ceiling. The operator is warned when two
// epochs pass the ceiling, with the numbers that show why, and not when they only reach it (MAG-6865).
func TestStickyClaimCeilingWarning(t *testing.T) {
	require.Nil(t, stickyClaimCeilingWarning(3*time.Hour, "ETH1"), "two epochs are exactly the ceiling, so the store holds the claim for all of them")
	require.Equal(t, []utils.Attribute{
		utils.LogAttr("epochDuration", 4*time.Hour),
		utils.LogAttr("requestedClaimTTL", 8*time.Hour),
		utils.LogAttr("ceiling", 6*time.Hour),
		utils.LogAttr("chain", "ETH1"),
	}, stickyClaimCeilingWarning(4*time.Hour, "ETH1"))
}
