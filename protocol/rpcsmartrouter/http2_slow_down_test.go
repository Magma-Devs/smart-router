package rpcsmartrouter

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5487: a server that asks the router to slow down at the HTTP/2 layer, with a stream reset or a
// GOAWAY carrying ENHANCE_YOUR_CALM, ends a JSON-RPC or REST attempt with an error Go's HTTP/2 stack
// words, and no status or body carries it. It is a rate limit: the provider is held off and not
// scored. Whether it may have reached the node depends on the stream: a reset, or a GOAWAY that
// closed the connection with the stream in flight, came on a stream the server took, so a write
// whose every copy ended this way is unclear. A GOAWAY for a stream above its last id is one the
// server never received, so that write is a plain failure. Either way it is not sent again.

// http2SlowDowns are the three ways a server asks the router to slow down once it has read the
// request's headers, the verdict each one gets, and whether it may have reached the node.
var http2SlowDowns = []struct {
	name           string
	answer         func(framer *http2.Framer)
	verdict        *common.RouterError
	mayHaveReached bool
}{
	{"stream reset", func(framer *http2.Framer) { _ = framer.WriteRSTStream(1, http2.ErrCodeEnhanceYourCalm) }, common.RouterErrorNodeHTTP2RateLimited, true},
	{"GOAWAY with the stream received", func(framer *http2.Framer) { _ = framer.WriteGoAway(1, http2.ErrCodeEnhanceYourCalm, nil) }, common.RouterErrorNodeHTTP2RateLimited, true},
	{"GOAWAY with the stream never received", func(framer *http2.Framer) { _ = framer.WriteGoAway(0, http2.ErrCodeEnhanceYourCalm, nil) }, common.RouterErrorNodeRateLimited, false},
}

// realHTTP2SlowDown is the error Go's own HTTP/2 client returns for a POST to a server that answers
// the request's headers with answer and closes the connection: the text the senders get, not one
// written by hand.
func realHTTP2SlowDown(t *testing.T, answer func(framer *http2.Framer)) error {
	t.Helper()
	certificateServer := httptest.NewUnstartedServer(nil)
	certificateServer.EnableHTTP2 = true
	certificateServer.StartTLS() // only for its certificate
	tlsConfig := certificateServer.TLS.Clone()
	certificateServer.Close()
	tlsConfig.NextProtos = []string{"h2"}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	served := make(chan struct{})
	go func() {
		defer close(served)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := io.ReadFull(conn, make([]byte, len(http2.ClientPreface))); err != nil {
			return
		}
		framer := http2.NewFramer(conn, conn)
		if err := framer.WriteSettings(); err != nil {
			return
		}
		for {
			frame, err := framer.ReadFrame()
			if err != nil {
				return
			}
			switch frame := frame.(type) {
			case *http2.SettingsFrame:
				if !frame.IsAck() {
					_ = framer.WriteSettingsAck()
				}
			case *http2.HeadersFrame:
				answer(framer)
				time.Sleep(50 * time.Millisecond) // the client reads the frame before the connection closes
				return
			}
		}
	}()

	transport := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	response, err := client.Post("https://"+listener.Addr().String()+"/", "application/json",
		strings.NewReader(`{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x01"],"id":1}`))
	if response != nil {
		_ = response.Body.Close()
	}
	require.Error(t, err, "the server asked the client to slow down, so the request must fail")
	<-served
	return err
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

// The sender reads each slow-down as a rate limit, released as one, that may have reached the node
// unless the server never received the stream. Never a request the router did not send
// (requestNeverSent): the server got it and refused it for rate, which is worth a hold-off, not a
// session released as if nothing had been asked.
func TestClassifyAndWrap_HTTP2SlowDownIsARateLimit(t *testing.T) {
	for _, slowDown := range http2SlowDowns {
		realErr := realHTTP2SlowDown(t, slowDown.answer)
		for _, transport := range []common.TransportType{common.TransportJsonRPC, common.TransportREST} {
			wrapped := classifyAndWrap(realErr, common.ChainFamilyEVM, transport)
			verdict := common.AsRouterError(wrapped)
			require.Same(t, slowDown.verdict, verdict, "%s: %v", slowDown.name, realErr)
			require.True(t, verdict.IsRateLimited(), slowDown.name)
			require.Equal(t, slowDown.mayHaveReached, verdict.MayHaveReachedNode, slowDown.name)
			require.True(t, isRateLimitedRelayOutcome(wrapped, &common.RelayResult{}), "%s: released as a rate limit", slowDown.name)
			require.False(t, requestNeverSent(wrapped), "%s: the server received the request's headers", slowDown.name)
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
			router := newSlowDownRouter(t, tc, chainParser, realHTTP2SlowDown(t, slowDown.answer), 1, refusalPeerAnswer)

			result, err := sendRefusalTestRequest(t, context.Background(), chainParser, router.server)
			require.NoError(t, err)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is answered by the backup")
			require.Equal(t, int64(1), router.backupHits.Load())
			router.requireHeldOffUnscored(t, registry, tc)
		})
	}
}

// A write whose every copy got a slow-down is not sent to the backup, and each primary is held off
// and not scored. When the server took each copy's stream the transaction may be on its way, so the
// write is reported unclear, as a lost answer. When it received none, the write did not run: the
// failure is the answer, and on JSON-RPC the router says the write was not sent (MAG-5232).
func TestWrite_HTTP2SlowDownOnEveryCopy_MAG5487(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range writeInterfaceCases[:2] {
		for _, slowDown := range http2SlowDowns {
			t.Run(tc.name+"/"+slowDown.name, func(t *testing.T) {
				registry := withFreshRelayHoldoff(t)
				chainParser := tc.parser(t)
				router := newSlowDownRouter(t, tc, chainParser, realHTTP2SlowDown(t, slowDown.answer), 2, tc.success)

				result, err := sendWrite(t, tc, chainParser, router.server)
				var unclear *unclearWriteError
				if slowDown.mayHaveReached {
					require.ErrorAs(t, err, &unclear)
					require.Same(t, errUnclearWriteAnswerLost, unclear)
				} else {
					require.Error(t, err)
					require.False(t, errors.As(err, &unclear), "no copy reached the server, so the outcome is known: %v", err)
					if writeOutcomeStatedOn(tc.apiInterface) {
						require.NotNil(t, result)
						outcome, _ := replyHeader(result.GetReply().GetMetadata(), common.WRITE_OUTCOME_HEADER_NAME)
						require.Equal(t, writeOutcomeNotSent, outcome, "the server received no copy, so the write was not sent")
					}
					if tc.apiInterface == spectypes.APIInterfaceRest {
						// The router's REST reply that the write was not sent (MAG-5256): every copy failed
						// before the server took a byte of it.
						require.Equal(t, http.StatusBadGateway, result.GetClientFacing().UpstreamStatus)
						require.Contains(t, string(result.GetClientFacing().UpstreamBody), `"router_error":"`+chainlib.RouterReplyNoProviderAnswer.Name+`"`)
					}
				}
				time.Sleep(100 * time.Millisecond)
				require.Zero(t, router.backupHits.Load(), "the write was sent again, to the backup")
				router.requireHeldOffUnscored(t, registry, tc)
			})
		}
	}
}
