package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// --- test doubles -----------------------------------------------------------

// stubGRPCSubscriptionManager records what the listener asked of it and lets the
// test drive the reply channel.
type stubGRPCSubscriptionManager struct {
	replies       chan *pairingtypes.RelayReply
	startErr      error
	firstReply    *pairingtypes.RelayReply
	startCalls    int
	startedWith   string // clientKey passed to StartSubscription, via ClientKey
	unsubscribed  chan string
	lastChainName string
	tracing       tracingIds // the caller ids on the context StartSubscription was given
}

func newStubGRPCSubscriptionManager() *stubGRPCSubscriptionManager {
	return &stubGRPCSubscriptionManager{
		replies:      make(chan *pairingtypes.RelayReply, 8),
		unsubscribed: make(chan string, 4),
		firstReply: &pairingtypes.RelayReply{
			Data:     []byte(`{"subscription_id":"router-1","status":"STREAMING"}`),
			Metadata: []pairingtypes.Metadata{{Name: "x-router-grpc-sub-id", Value: "router-1"}},
		},
	}
}

func (s *stubGRPCSubscriptionManager) StartSubscription(
	ctx context.Context,
	chainMessage ChainMessage,
	dappID string,
	consumerIp string,
	connectionUniqueId string,
	metricsData *metrics.RelayMetrics,
) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	s.startCalls++
	s.startedWith = s.ClientKey(dappID, consumerIp, connectionUniqueId)
	s.lastChainName = chainMessage.GetApi().Name
	s.tracing = tracingIdsFromContext(ctx)
	if s.startErr != nil {
		return nil, nil, s.startErr
	}
	return s.firstReply, s.replies, nil
}

func (s *stubGRPCSubscriptionManager) UnsubscribeAll(ctx context.Context, clientKey string) error {
	s.unsubscribed <- clientKey
	return nil
}

func (s *stubGRPCSubscriptionManager) ClientKey(dappID, consumerIp, connectionUniqueId string) string {
	return dappID + ":" + consumerIp + ":" + connectionUniqueId
}

// stubRelaySender implements the slice of RelaySender the streaming callback uses, and
// the unary path's SendRelay when a reply is configured.
type stubRelaySender struct {
	parser     *GrpcChainParser
	parseErr   error
	parseCalls int
	reply      []byte // when set, SendRelay answers with it instead of refusing the call
	sendErr    error  // when set, SendRelay fails with it
	// failedResult is the result SendRelay returns beside sendErr, as a relay that recorded its
	// failure does; nil when unset.
	failedResult *common.RelayResult

	mu      sync.Mutex
	tracing *tracingIds // the caller ids on the context of the last ParseRelay or SendRelay
}

func (s *stubRelaySender) SendRelay(ctx context.Context, url, req, connectionType, dappID, consumerIp string, analytics *metrics.RelayMetrics, metadataValues []pairingtypes.Metadata) (*common.RelayResult, error) {
	s.noteTracing(ctx)
	if s.sendErr != nil {
		return s.failedResult, s.sendErr
	}
	if s.reply == nil {
		return nil, errors.New("not used")
	}
	return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: s.reply}}, nil
}

func (s *stubRelaySender) noteTracing(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := tracingIdsFromContext(ctx)
	s.tracing = &ids
}

// lastTracing reports the caller ids seen on the most recent call, and whether there was one.
func (s *stubRelaySender) lastTracing() (tracingIds, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tracing == nil {
		return tracingIds{}, false
	}
	return *s.tracing, true
}

func (s *stubRelaySender) ParseRelay(ctx context.Context, url, req, connectionType, dappID, consumerIp string, metadata []pairingtypes.Metadata) (ProtocolMessage, error) {
	s.noteTracing(ctx)
	s.parseCalls++
	if s.parseErr != nil {
		return nil, s.parseErr
	}
	chainMessage, err := s.parser.ParseMsg(url, []byte(req), connectionType, metadata, extensionslib.ExtensionInfo{LatestBlock: 0})
	if err != nil {
		return nil, err
	}
	return NewProtocolMessage(chainMessage, nil, nil, dappID, consumerIp), nil
}

func (s *stubRelaySender) SendParsedRelay(ctx context.Context, analytics *metrics.RelayMetrics, protocolMessage ProtocolMessage) (*common.RelayResult, error) {
	return nil, errors.New("not used")
}

// --- fixtures ---------------------------------------------------------------

const (
	streamingApiName = "sui.rpc.v2.SubscriptionService/SubscribeCheckpoints"
	unaryApiName     = "sui.rpc.v2.LedgerService/GetCheckpoint"
)

// grpcParserWithSubscription builds a real parser from spec JSON: one gRPC API
// carrying a SUBSCRIBE parse directive and one that is not, so the classification
// split comes out of the same spec-shaped input an operator would write.
//
// SUBSCRIBE is the only sanctioned way to declare a subscription — lava-specs keeps
// `category.subscription` on its removed-fields list and rejects any spec with it.
func grpcParserWithSubscription() *GrpcChainParser {
	raw := `{
      "index": "SUIT", "name": "Sui Testnet", "enabled": true, "average_block_time": 222,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [
          {"name": "` + streamingApiName + `", "enabled": true, "compute_units": 10,
           "category": {"deterministic": false, "stateful": 0, "hanging_api": true}},
          {"name": "` + unaryApiName + `", "enabled": true, "compute_units": 10,
           "category": {"deterministic": true, "stateful": 0}}
        ],
        "parse_directives": [
          {"function_tag": "SUBSCRIBE", "api_name": "` + streamingApiName + `"}
        ]
      }]
    }`
	var spec spectypes.Spec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		panic(err)
	}
	parser, err := NewGrpcChainParser()
	if err != nil {
		panic(err)
	}
	parser.SetSpec(spec)
	return parser
}

func newStreamingListener(t *testing.T, sender *stubRelaySender) *GrpcChainListener {
	t.Helper()
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &GrpcChainListener{
		chainListenerBase: chainListenerBase{
			endpoint:    &routersession.RPCEndpoint{ChainID: "SUI", ApiInterface: spectypes.APIInterfaceGrpc},
			relaySender: sender,
			logger:      logger,
		},
		chainParser: sender.parser,
	}
}

// --- tests ------------------------------------------------------------------

// TestIsGrpcSubscription pins the classification the whole change hangs on: it comes
// from the spec, so it is available whether or not upstream reflection answers.
func TestIsGrpcSubscription(t *testing.T) {
	parser := grpcParserWithSubscription()

	streaming, err := parser.ParseMsg(streamingApiName, []byte("{}"), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	require.True(t, IsGrpcSubscription(streaming), "an API carrying a SUBSCRIBE directive must classify as streaming")

	unary, err := parser.ParseMsg(unaryApiName, []byte("{}"), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	require.False(t, IsGrpcSubscription(unary), "an ordinary query must not classify as streaming")

	require.False(t, IsGrpcSubscription(nil), "a nil message must not classify as streaming")
}

// TestIsGrpcSubscription_OnlyGrpcInterface keeps the check scoped to gRPC. The same
// SUBSCRIBE tag marks WebSocket subscriptions, and those belong to the WS path — a
// jsonrpc eth_subscribe must not be mistaken for a gRPC stream.
func TestIsGrpcSubscription_OnlyGrpcInterface(t *testing.T) {
	raw := `{
      "index": "ETH1", "name": "Ethereum", "enabled": true, "average_block_time": 13000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "jsonrpc", "internal_path": "", "type": "POST", "add_on": ""},
        "apis": [{"name": "eth_subscribe", "enabled": true, "compute_units": 10,
                  "category": {"deterministic": false, "stateful": 0}}],
        "parse_directives": [{"function_tag": "SUBSCRIBE", "api_name": "eth_subscribe"}]
      }]
    }`
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(raw), &spec))
	parser, err := NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)

	message, err := parser.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`), "POST", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	require.True(t, IsFunctionTagOfType(message, spectypes.FUNCTION_TAG_SUBSCRIBE), "the WS path must still see its own SUBSCRIBE tag")
	require.False(t, IsGrpcSubscription(message), "IsGrpcSubscription is gRPC-scoped; a jsonrpc subscribe is not one")
}

// TestSpecSubscriptionTagGatesStreamingCallback covers the boot-time question that
// decides whether the listener installs the streaming callback at all. Getting it
// wrong in one direction costs a wasted parse on every request; in the other it
// silently disables streaming for a chain that needs it.
func TestSpecSubscriptionTagGatesStreamingCallback(t *testing.T) {
	_, _, found := grpcParserWithSubscription().GetParsingByTag(spectypes.FUNCTION_TAG_SUBSCRIBE)
	require.True(t, found, "a spec carrying a SUBSCRIBE directive must enable the streaming callback")

	raw := `{
      "index": "COSMOSHUB", "name": "Cosmos Hub", "enabled": true, "average_block_time": 6000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [{"name": "` + unaryApiName + `", "enabled": true, "compute_units": 10,
                  "category": {"deterministic": true, "stateful": 0}}]
      }]
    }`
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(raw), &spec))
	unaryOnly, err := NewGrpcChainParser()
	require.NoError(t, err)
	unaryOnly.SetSpec(spec)

	_, _, found = unaryOnly.GetParsingByTag(spectypes.FUNCTION_TAG_SUBSCRIBE)
	require.False(t, found, "a spec with no subscriptions must not pay the per-request parse")
}

// TestStreamRelayCallback_StreamsSubscription is the wiring MAG-2643 was opened for:
// a spec-declared streaming method reaches StartSubscription and its per-client channel
// comes back as the payload channel grpcproxy pumps.
func TestStreamRelayCallback_StreamsSubscription(t *testing.T) {
	sender := &stubRelaySender{parser: grpcParserWithSubscription()}
	listener := newStreamingListener(t, sender)
	manager := newStubGRPCSubscriptionManager()

	callback := listener.makeStreamRelayCallback(manager, false)
	response, err := callback(context.Background(), streamingApiName, []byte("{}"))
	require.NoError(t, err)
	require.NotNil(t, response, "a spec-declared subscription must be served as a stream")
	require.Equal(t, 1, manager.startCalls)
	require.Equal(t, streamingApiName, manager.lastChainName)

	// The subscription id rides in the headers. The acknowledgement payload does not
	// go on the wire — it is JSON and would not decode as the method's output type.
	require.Equal(t, []string{"router-1"}, response.Metadata.Get("x-router-grpc-sub-id"))

	manager.replies <- &pairingtypes.RelayReply{Data: []byte("checkpoint-1")}
	manager.replies <- &pairingtypes.RelayReply{Data: []byte("checkpoint-2")}
	require.Equal(t, []byte("checkpoint-1"), receiveWithin(t, response.Replies))
	require.Equal(t, []byte("checkpoint-2"), receiveWithin(t, response.Replies))

	// Upstream end closes the forwarded channel, which is how grpcproxy learns to
	// close the client stream with OK.
	close(manager.replies)
	_, open := <-response.Replies
	require.False(t, open, "closing the manager's channel must close the forwarded channel")
}

// TestStreamRelayCallback_DropsTransportOwnedHeaders keeps the acknowledgement's own
// framing off the wire. createStreamAcknowledgement tags its payload
// `content-type: application/json`, which is true of that payload and false of every
// frame the client actually receives — those are application/grpc, a header the HTTP/2
// transport writes itself. Forwarding the ack's metadata wholesale sent both.
func TestStreamRelayCallback_DropsTransportOwnedHeaders(t *testing.T) {
	sender := &stubRelaySender{parser: grpcParserWithSubscription()}
	listener := newStreamingListener(t, sender)
	manager := newStubGRPCSubscriptionManager()

	// Byte-for-byte what createStreamAcknowledgement mints, content-type included.
	manager.firstReply = &pairingtypes.RelayReply{
		Data: []byte(`{"subscription_id":"router-1","status":"STREAMING"}`),
		Metadata: []pairingtypes.Metadata{
			{Name: "x-router-grpc-sub-id", Value: "router-1"},
			{Name: "content-type", Value: "application/json"},
		},
	}

	response, err := listener.makeStreamRelayCallback(manager, false)(context.Background(), streamingApiName, []byte("{}"))
	require.NoError(t, err)
	require.NotNil(t, response)

	require.Equal(t, []string{"router-1"}, response.Metadata.Get("x-router-grpc-sub-id"),
		"the subscription id is the one value that has to reach the client")
	require.Empty(t, response.Metadata.Get("content-type"),
		"the transport owns content-type; a second one on the wire is at best redundant and at worst rejected")
}

// TestStreamResponseHeaders_FiltersReservedKeys pins the filter itself, so the set stays
// honest as headers are added — the callback test above only exercises the live case.
func TestStreamResponseHeaders_FiltersReservedKeys(t *testing.T) {
	headers := streamResponseHeaders([]pairingtypes.Metadata{
		{Name: "x-router-grpc-sub-id", Value: "router-1"},
		{Name: "Content-Type", Value: "application/json"},
		{Name: "content-length", Value: "42"},
		{Name: "GRPC-Status", Value: "0"},
		{Name: "grpc-message", Value: "ok"},
		{Name: "grpc-encoding", Value: "gzip"},
		{Name: "grpc-accept-encoding", Value: "gzip"},
		{Name: "TE", Value: "trailers"},
		{Name: "X-Custom", Value: "kept"},
	})

	require.Equal(t, metadata.MD{
		"x-router-grpc-sub-id": []string{"router-1"},
		"x-custom":             []string{"kept"},
	}, headers, "only transport-owned keys are dropped, and matching is case-insensitive")
}

// TestStreamRelayCallback_UnaryFallsThrough proves ordinary gRPC queries are untouched:
// no subscription is started and the proxy is told to use the unary path.
func TestStreamRelayCallback_UnaryFallsThrough(t *testing.T) {
	sender := &stubRelaySender{parser: grpcParserWithSubscription()}
	listener := newStreamingListener(t, sender)
	manager := newStubGRPCSubscriptionManager()

	response, err := listener.makeStreamRelayCallback(manager, false)(context.Background(), unaryApiName, []byte("{}"))
	require.NoError(t, err)
	require.Nil(t, response, "a unary method must fall through to the unary callback")
	require.Zero(t, manager.startCalls, "no upstream subscription may be opened for a unary method")
}

// TestStreamRelayCallback_UnparseableFallsThrough keeps error reporting where it was:
// an unknown method must produce the unary path's existing error, not a new one.
func TestStreamRelayCallback_UnparseableFallsThrough(t *testing.T) {
	sender := &stubRelaySender{parser: grpcParserWithSubscription(), parseErr: errors.New("api not supported")}
	listener := newStreamingListener(t, sender)
	manager := newStubGRPCSubscriptionManager()

	response, err := listener.makeStreamRelayCallback(manager, false)(context.Background(), "unknown.Service/Method", []byte("{}"))
	require.NoError(t, err, "the streaming callback must not claim an error it does not own")
	require.Nil(t, response)
	require.Zero(t, manager.startCalls)
}

// TestStreamRelayCallback_ReleasesClientOnClose covers the disconnect half: the Close
// grpcproxy runs when the client stream ends must drop this client upstream.
func TestStreamRelayCallback_ReleasesClientOnClose(t *testing.T) {
	sender := &stubRelaySender{parser: grpcParserWithSubscription()}
	listener := newStreamingListener(t, sender)
	manager := newStubGRPCSubscriptionManager()

	response, err := listener.makeStreamRelayCallback(manager, false)(context.Background(), streamingApiName, []byte("{}"))
	require.NoError(t, err)
	require.NotNil(t, response.Close)

	response.Close()
	select {
	case released := <-manager.unsubscribed:
		require.Equal(t, manager.startedWith, released,
			"the key released on disconnect must be the key the subscription was started under")
	case <-time.After(time.Second):
		t.Fatal("Close did not release the client upstream")
	}
}

// TestStreamRelayCallback_StartFailurePropagates: a failed subscribe (no endpoints, a node that is
// down, reflection down, a limit, a request the method cannot read, a method that does not stream)
// must surface to the client instead of an empty stream, with the router's own status: the
// manager's reason is for the router's log and relay_end (MAG-5697).
func TestStreamRelayCallback_StartFailurePropagates(t *testing.T) {
	for _, tc := range []struct {
		name     string
		startErr error
		code     codes.Code
		message  string
	}{
		{"no endpoint", errors.New("failed to select endpoint: no gRPC endpoints available"), codes.Unavailable, "subscription could not be started"},
		{"a node that is down", fmt.Errorf("failed to create stream: %w", status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp 10.0.0.7:9090: connect: connection refused"`)), codes.Unavailable, "subscription could not be started"},
		{"a client at its limit", fmt.Errorf("client %w (10)", ErrSubscriptionLimitReached), codes.ResourceExhausted, "subscription limit reached"},
		{"the router at its limit", fmt.Errorf("global %w (5000)", ErrSubscriptionLimitReached), codes.ResourceExhausted, "subscription limit reached"},
		{"a JSON request the method's input does not read", fmt.Errorf("failed to create stream: failed to parse JSON request: %w: %v", ErrSubscriptionRequestNotValidJSON, errors.New("bad input: expecting string ; instead got 5")), codes.InvalidArgument, "the request message is not valid JSON for the method"},
		{"a binary request the method's input does not decode", fmt.Errorf("failed to create stream: failed to parse proto request: %w: %v", ErrSubscriptionRequestDoesNotDecode, errors.New("bad input; field x.Request.host requires length-delimited wire type")), codes.InvalidArgument, "the request message does not decode as the method's input message"},
		{"a refusal the listeners give a single-reply call", fmt.Errorf("failed to select endpoint: %w", routersession.SelectedProviderNotConfiguredError), codes.InvalidArgument, routersession.SelectedProviderNotConfiguredError.Error()},
		{"a method the node does not describe as server-streaming", fmt.Errorf("%w: test.v1.Feed/Subscribe", ErrSubscriptionMethodNotServerStreaming), codes.Unimplemented, "the method is not a server-streaming method"},
		{"a request refusal under the address redaction", common.WithoutNodeAddress(fmt.Errorf("failed to create stream: failed to parse JSON request: %w: %v", ErrSubscriptionRequestNotValidJSON, errors.New(`json: unknown field "10.0.0.7:9090"`)), "grpc://10.0.0.7:9090"), codes.InvalidArgument, "the request message is not valid JSON for the method"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender := &stubRelaySender{parser: grpcParserWithSubscription()}
			listener := newStreamingListener(t, sender)
			manager := newStubGRPCSubscriptionManager()
			manager.startErr = tc.startErr

			response, err := listener.makeStreamRelayCallback(manager, false)(context.Background(), streamingApiName, []byte("{}"))
			require.Nil(t, response)
			st, ok := status.FromError(err)
			require.True(t, ok, "a status of the router's own: %v", err)
			require.Equal(t, tc.code, st.Code())
			require.Equal(t, tc.message, st.Message())
		})
	}
}

// reportingRelaySender records the subscription requests a listener reports.
type reportingRelaySender struct {
	*stubRelaySender
	mu      sync.Mutex
	reports []subscriptionReport
}

type subscriptionReport struct {
	method      string
	err         error
	guid        bool // the report's context names the request
	recordsSent bool // the manager could record on the report's context
}

func (r *reportingRelaySender) ReportSubscriptionRelay(ctx context.Context, protocolMessage ProtocolMessage, _ time.Time, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, guid := utils.GetUniqueIdentifier(ctx)
	r.reports = append(r.reports, subscriptionReport{
		method:      protocolMessage.GetApi().Name,
		err:         err,
		guid:        guid,
		recordsSent: SubscriptionUpstreamFrom(ctx) != nil,
	})
}

// A stream's open is a subscription request, reported once with what the manager returned, on a
// context the manager can record on. A unary call that falls through is the unary path's to report.
func TestStreamRelayCallback_ReportsEachStreamOpen(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		startErr     error
		reports      int
	}{
		{"a stream that opens", streamingApiName, nil, 1},
		{"a stream that fails to open", streamingApiName, errors.New("no gRPC endpoints available"), 1},
		{"a unary call", unaryApiName, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender := &reportingRelaySender{stubRelaySender: &stubRelaySender{parser: grpcParserWithSubscription()}}
			listener := newStreamingListener(t, sender.stubRelaySender)
			listener.relaySender = sender
			manager := newStubGRPCSubscriptionManager()
			manager.startErr = tc.startErr

			_, _ = listener.makeStreamRelayCallback(manager, false)(context.Background(), tc.method, []byte("{}"))

			sender.mu.Lock()
			defer sender.mu.Unlock()
			require.Len(t, sender.reports, tc.reports)
			if tc.reports == 0 {
				return
			}
			report := sender.reports[0]
			require.Equal(t, tc.method, report.method)
			require.Equal(t, tc.startErr, report.err, "the manager's error, which relay_end records")
			require.True(t, report.guid, "the stream's GUID")
			require.True(t, report.recordsSent, "the manager could say what it did upstream")
		})
	}
}

// TestForwardSubscriptionReplies_StopsWhenClientGone guards the forwarder against
// leaking: once the client stream's context is done nobody reads the payload channel,
// so an unconditional send would park this goroutine for the process lifetime.
func TestForwardSubscriptionReplies_StopsWhenClientGone(t *testing.T) {
	sender := &stubRelaySender{parser: grpcParserWithSubscription()}
	listener := newStreamingListener(t, sender)

	replies := make(chan *pairingtypes.RelayReply, 4)
	replies <- &pairingtypes.RelayReply{Data: []byte("one")}
	replies <- &pairingtypes.RelayReply{Data: []byte("two")}

	ctx, cancel := context.WithCancel(context.Background())
	payloads := listener.forwardSubscriptionReplies(ctx, replies, *metrics.NewRelayAnalytics("dapp", "SUI", spectypes.APIInterfaceGrpc), nil)

	require.Equal(t, []byte("one"), receiveWithin(t, payloads))
	cancel() // client disconnects with "two" still queued and nobody reading

	select {
	case _, open := <-payloads:
		// Either the queued message lands first or the channel is already closed;
		// both are fine. What matters is that the goroutine finished.
		if open {
			_, open = <-payloads
			require.False(t, open, "forwarder must close its channel once the client is gone")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("forwarder is still parked on a send nobody will read")
	}
}

func receiveWithin(t *testing.T, ch <-chan []byte) []byte {
	t.Helper()
	select {
	case payload := <-ch:
		return payload
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a forwarded stream message")
		return nil
	}
}
