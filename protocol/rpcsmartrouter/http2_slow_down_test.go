package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5487: a server that asks the router to slow down at the HTTP/2 layer, with a stream reset or a
// GOAWAY carrying ENHANCE_YOUR_CALM, ends a JSON-RPC or REST attempt with an error Go's HTTP/2 stack
// words, and no status or body carries it. It is a rate limit: the provider is held off and not
// scored. And it may have reached the node, since the server had taken the stream: a write whose
// every copy ended this way is unclear, and is not sent again.

// http2SlowDowns are the errors the senders get from Go's HTTP/2 transport for it.
var http2SlowDowns = []struct {
	name string
	err  error
}{
	{"stream reset", errors.New(`Post "https://node.example/": stream error: stream ID 3; ENHANCE_YOUR_CALM; received from peer`)},
	{"GOAWAY", errors.New(`Post "https://node.example/": http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=ENHANCE_YOUR_CALM, debug=""`)},
}

// slowDownConnection is an HTTP upstream connection whose every request ends with err, and which
// counts them.
type slowDownConnection struct {
	nodeURL common.NodeUrl
	err     error
	calls   atomic.Int64
}

func (c *slowDownConnection) DoHTTPRequest(context.Context, routersession.HTTPRequestParams) (*routersession.HTTPDirectRPCResponse, error) {
	c.calls.Add(1)
	return nil, c.err
}

func (c *slowDownConnection) SendRequest(context.Context, []byte, map[string]string) (*routersession.DirectRPCResponse, error) {
	c.calls.Add(1)
	return nil, c.err
}

func (c *slowDownConnection) GetProtocol() routersession.DirectRPCProtocol {
	return routersession.DirectRPCProtocolHTTPS
}
func (c *slowDownConnection) Close() error                { return nil }
func (c *slowDownConnection) GetURL() string              { return c.nodeURL.Url }
func (c *slowDownConnection) GetNodeUrl() *common.NodeUrl { return &c.nodeURL }

// slowDownRouter is a router on tc's chain and interface whose primaries end every request with a
// slow-down, with one backup that answers backupBody inside a 200.
type slowDownRouter struct {
	server      *RPCSmartRouterServer
	connections []*slowDownConnection
	primaries   []*routersession.ConsumerSessionsWithProvider
	backupHits  *atomic.Int64
}

func newSlowDownRouter(t *testing.T, tc writeInterfaceCase, chainParser chainlib.ChainParser, slowDown error, primaries int, backupBody string) *slowDownRouter {
	t.Helper()
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: tc.apiInterface}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, tc.chainID)
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	router := &slowDownRouter{backupHits: &atomic.Int64{}}

	primaryTier := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i := range primaries {
		connection := &slowDownConnection{nodeURL: common.NodeUrl{Url: fmt.Sprintf("https://slow-down-%d.example", i)}, err: slowDown}
		endpoint := &routersession.Endpoint{NetworkAddress: connection.nodeURL.Url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider(fmt.Sprintf("slow-down-%d", i), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		primaryTier[uint64(i)] = provider
		router.connections = append(router.connections, connection)
		router.primaries = append(router.primaries, provider)
	}

	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		router.backupHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(backupBody))
	}))
	t.Cleanup(backup.Close)
	connection, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: backup.URL + tc.nodeURLPath}, 5, "")
	require.NoError(t, err)
	endpoint := &routersession.Endpoint{NetworkAddress: backup.URL + tc.nodeURLPath, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	backupProvider := routersession.NewConsumerSessionWithProvider("backup", []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	backupProvider.StaticProvider = true
	require.NoError(t, csm.UpdateAllProviders(1, primaryTier, map[uint64]*routersession.ConsumerSessionsWithProvider{uint64(primaries): backupProvider}))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	router.server = &RPCSmartRouterServer{
		listenEndpoint:     rpcEndpoint,
		chainParser:        chainParser,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:     csm,
		rpcSmartRouterLogs: logs,
	}
	return router
}

// requireHeldOffUnscored checks that every primary was asked once, is held off, took no failure on
// any session, and still has its endpoint switched on.
func (r *slowDownRouter) requireHeldOffUnscored(t *testing.T, registry *holdoff.Registry, tc writeInterfaceCase) {
	t.Helper()
	for i, provider := range r.primaries {
		require.Equal(t, int64(1), r.connections[i].calls.Load(), "provider %s was asked once", provider.PublicAddress)
		require.True(t, registry.HeldOff(holdoff.ProviderKey(tc.chainID, tc.apiInterface, provider.PublicAddress), r.connections[i].nodeURL.Url),
			"provider %s is held off", provider.PublicAddress)
		provider.Lock.RLock()
		for _, session := range provider.Sessions {
			require.Empty(t, session.ConsecutiveErrors, "provider %s took a failure", provider.PublicAddress)
		}
		for _, endpoint := range provider.Endpoints {
			require.True(t, endpoint.HealthSnapshot().Enabled, "provider %s had its endpoint switched off", provider.PublicAddress)
		}
		provider.Lock.RUnlock()
	}
}

// The sender reads the slow-down as a rate limit that may have reached the node.
func TestClassifyAndWrap_HTTP2SlowDownIsARateLimitThatMayHaveReachedTheNode(t *testing.T) {
	for _, slowDown := range http2SlowDowns {
		for _, transport := range []common.TransportType{common.TransportJsonRPC, common.TransportREST} {
			wrapped := classifyAndWrap(slowDown.err, common.ChainFamilyEVM, transport)
			verdict := common.AsRouterError(wrapped)
			require.Same(t, common.RouterErrorNodeHTTP2RateLimited, verdict, slowDown.name)
			require.True(t, verdict.IsRateLimited(), slowDown.name)
			require.True(t, verdict.MayHaveReachedNode, slowDown.name)
			require.True(t, isRateLimitedRelayOutcome(wrapped, &common.RelayResult{}), "%s: released as a rate limit", slowDown.name)
		}
	}
}

// A read whose primary asked the router to slow down is answered by the backup, and the primary is
// held off and not scored.
func TestJSONRPCRead_HTTP2SlowDownHoldsTheProviderOffUnscored_MAG5487(t *testing.T) {
	rand.InitRandomSeed()
	tc := writeInterfaceCases[0]
	for _, slowDown := range http2SlowDowns {
		t.Run(slowDown.name, func(t *testing.T) {
			registry := withFreshRelayHoldoff(t)
			chainParser := tc.parser(t)
			router := newSlowDownRouter(t, tc, chainParser, slowDown.err, 1, refusalPeerAnswer)

			result, err := sendRefusalTestRequest(t, context.Background(), chainParser, router.server)
			require.NoError(t, err)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is answered by the backup")
			require.Equal(t, int64(1), router.backupHits.Load())
			router.requireHeldOffUnscored(t, registry, tc)
		})
	}
}

// A write whose every copy got a slow-down is reported unclear, as a lost answer, and is not sent to
// the backup: the server had taken each copy's stream, so the transaction may be on its way. Each
// primary is held off and not scored.
func TestWrite_HTTP2SlowDownOnEveryCopyIsUnclear_MAG5487(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range writeInterfaceCases[:2] {
		for _, slowDown := range http2SlowDowns {
			t.Run(tc.name+"/"+slowDown.name, func(t *testing.T) {
				registry := withFreshRelayHoldoff(t)
				chainParser := tc.parser(t)
				router := newSlowDownRouter(t, tc, chainParser, slowDown.err, 2, tc.success)

				_, err := sendWrite(t, tc, chainParser, router.server)
				var unclear *unclearWriteError
				require.ErrorAs(t, err, &unclear)
				require.Same(t, errUnclearWriteAnswerLost, unclear)
				time.Sleep(100 * time.Millisecond)
				require.Zero(t, router.backupHits.Load(), "the write was sent again, to the backup")
				router.requireHeldOffUnscored(t, registry, tc)
			})
		}
	}
}
