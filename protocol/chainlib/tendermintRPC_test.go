package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTendermintParseMessage(t *testing.T) {
	apip := &TendermintChainParser{
		BaseChainParser: BaseChainParser{
			serverApis: map[ApiKey]ApiContainer{
				{Name: "API1", ConnectionType: connectionType_test}: {api: &spectypes.Api{
					Name:    "API1",
					Enabled: true,
					BlockParsing: spectypes.BlockParser{
						ParserArg:  []string{"latest"},
						ParserFunc: spectypes.PARSER_FUNC_DEFAULT,
					},
				}, collectionKey: CollectionKey{ConnectionType: connectionType_test}},
			},
			apiCollections: map[CollectionKey]*spectypes.ApiCollection{{ConnectionType: connectionType_test}: {Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceTendermintRPC}}},
		},
	}

	data := rpcInterfaceMessages.TendermintrpcMessage{
		JsonrpcMessage: rpcInterfaceMessages.JsonrpcMessage{
			Method: "API1",
		},
		Path: "",
	}

	marshalledData, _ := json.Marshal(data)

	msg, err := apip.ParseMsg("API1", marshalledData, connectionType_test, nil, extensionslib.ExtensionInfo{LatestBlock: 0})

	assert.Nil(t, err)
	assert.Equal(t, msg.GetApi().Name, apip.serverApis[ApiKey{Name: "API1", ConnectionType: connectionType_test}].api.Name)
	requestedBlock, _ := msg.RequestedBlock()
	assert.Equal(t, requestedBlock, int64(-2))
}

func TestTendermintRpcChainProxy(t *testing.T) {
	ctx := context.Background()
	serverHandle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Handle the incoming request and provide the desired response
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{
			"jsonrpc": "2.0",
			"id": 1,"result": {
				"sync_info": {
					"latest_block_height": "1947"
				},
				"block_id": {
					"hash": "ABABABABABABABABABABABAB"
				}
			}
		}`)
	})

	chainParser, chainProxy, chainFetcher, closeServer, _, err := CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandle, nil, "../../", nil)
	require.NoError(t, err)
	require.NotNil(t, chainParser)
	require.NotNil(t, chainProxy)
	require.NotNil(t, chainFetcher)
	block, err := chainFetcher.FetchLatestBlockNum(ctx)
	require.Greater(t, block, int64(0))
	require.NoError(t, err)
	_, err = chainFetcher.FetchBlockHashByNum(ctx, block)
	require.NoError(t, err)
	if closeServer != nil {
		closeServer()
	}
}

func TestTendermintRpcBatchSizeLimit(t *testing.T) {
	ctx := context.Background()

	// Set a batch size limit of 2
	originalLimit := MaxBatchRequestSize
	MaxBatchRequestSize = 2
	defer func() { MaxBatchRequestSize = originalLimit }()

	serverHandle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"block_id":{},"block":{}}}`)
	})

	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandle, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	// Test: batch within limit should succeed
	batchWithinLimit := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}},{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}}]`
	_, err = chainParser.ParseMsg("", []byte(batchWithinLimit), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)

	// Test: batch exceeding limit should fail
	batchExceedingLimit := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}},{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}},{"jsonrpc":"2.0","id":3,"method":"block","params":{"height":"101"}}]`
	_, err = chainParser.ParseMsg("", []byte(batchExceedingLimit), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrBatchRequestSizeExceeded))

	// Test: single request should always succeed regardless of limit
	singleRequest := `{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}}`
	_, err = chainParser.ParseMsg("", []byte(singleRequest), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)

	// Test: when limit is 0 (unlimited), large batches should succeed
	MaxBatchRequestSize = 0
	largeBatch := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}},{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}},{"jsonrpc":"2.0","id":3,"method":"block","params":{"height":"101"}},{"jsonrpc":"2.0","id":4,"method":"block","params":{"height":"102"}},{"jsonrpc":"2.0","id":5,"method":"block","params":{"height":"103"}}]`
	_, err = chainParser.ParseMsg("", []byte(largeBatch), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
}

func TestTendermintRpcBatchCall(t *testing.T) {
	ctx := context.Background()
	gotCalled := false
	batchCallData := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}},{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}}]`
	const response = `[{"jsonrpc":"2.0","id":1,"result":{"block_id":{},"block":{}}},{"jsonrpc":"2.0","id":2,"result":{"block_id":{},"block":{}}}]`
	serverHandle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCalled = true
		data := make([]byte, len([]byte(batchCallData)))
		r.Body.Read(data)
		// require.NoError(t, err)
		require.Equal(t, batchCallData, string(data))
		// Handle the incoming request and provide the desired response
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, response)
	})

	chainParser, chainProxy, chainFetcher, closeServer, _, err := CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandle, nil, "../../", nil)
	require.NoError(t, err)
	require.NotNil(t, chainParser)
	require.NotNil(t, chainProxy)
	require.NotNil(t, chainFetcher)

	chainMessage, err := chainParser.ParseMsg("", []byte(batchCallData), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)

	// A batch's compute units must be the sum of its member methods' compute_units.
	// Guards that batch CU accounting stays driven solely by compute_units after
	// extra_compute_units is removed from the spec model.
	sumCU := uint64(0)
	for _, single := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}}`,
	} {
		singleMsg, errSingle := chainParser.ParseMsg("", []byte(single), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, errSingle)
		sumCU += singleMsg.GetApi().ComputeUnits
	}
	require.Greater(t, sumCU, uint64(0), "member compute_units must sum to > 0, else the equality below is vacuous")
	require.Equal(t, sumCU, chainMessage.GetApi().ComputeUnits, "batch CU must equal the sum of member compute_units")

	requestedBlock, earliestReqBlock := chainMessage.RequestedBlock()
	require.Equal(t, int64(100), requestedBlock)
	require.Equal(t, int64(99), earliestReqBlock)
	relayReply, _, _, err := chainProxy.SendNodeMsg(ctx, chainMessage, nil)
	require.True(t, gotCalled)
	require.NoError(t, err)
	require.NotNil(t, relayReply)
	require.Equal(t, response, string(relayReply.RelayReply.Data))
	defer func() {
		if closeServer != nil {
			closeServer()
		}
	}()
}

func TestTendermintRpcSingleElementBatchRequestedBlock(t *testing.T) {
	ctx := context.Background()
	serverHandle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `[{"jsonrpc":"2.0","id":1,"result":{"block_id":{},"block":{}}}]`)
	})

	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandle, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	// Single-element batch requesting a historical block
	singleBatch := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"500"}}]`
	chainMessage, err := chainParser.ParseMsg("", []byte(singleBatch), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)

	// Must be detected as batch
	require.True(t, chainMessage.IsBatch(), "single-element array must be treated as batch")

	// earliestRequestedBlock must equal latestRequestedBlock, NOT spectypes.LATEST_BLOCK
	latest, earliest := chainMessage.RequestedBlock()
	require.Equal(t, int64(500), latest, "latestRequestedBlock should be 500")
	require.Equal(t, int64(500), earliest, "earliestRequestedBlock must equal latest for single-element batch, not LATEST_BLOCK")
}

func TestTendermintRpcBatchCallWithSameID(t *testing.T) {
	ctx := context.Background()
	gotCalled := false
	batchCallData := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}},{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"100"}}]`
	const response = `[{"jsonrpc":"2.0","id":1,"result":{"block_id1111111111":{},"block":{}}},{"jsonrpc":"2.0","id":1,"result":{"block_id222222":{},"block":{}}}]`

	const nodeResponse = `[{"jsonrpc":"2.0","id":1,"result":{"block_id1111111111":{},"block":{}}},{"jsonrpc":"2.0","id":2,"result":{"block_id222222":{},"block":{}}}]`
	nodeBatchCallData := `[{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}},{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}}]`
	serverHandle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCalled = true
		data := make([]byte, len([]byte(nodeBatchCallData)))
		r.Body.Read(data)
		// require.NoError(t, err)
		require.Equal(t, nodeBatchCallData, string(data))
		// Handle the incoming request and provide the desired response
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, nodeResponse)
	})

	chainParser, chainProxy, chainFetcher, closeServer, _, err := CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandle, nil, "../../", nil)
	require.NoError(t, err)
	require.NotNil(t, chainParser)
	require.NotNil(t, chainProxy)
	require.NotNil(t, chainFetcher)

	chainMessage, err := chainParser.ParseMsg("", []byte(batchCallData), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)

	// A batch's compute units must be the sum of its member methods' compute_units.
	// Guards that batch CU accounting stays driven solely by compute_units after
	// extra_compute_units is removed from the spec model.
	sumCU := uint64(0)
	for _, single := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"block","params":{"height":"99"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"block","params":{"height":"100"}}`,
	} {
		singleMsg, errSingle := chainParser.ParseMsg("", []byte(single), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, errSingle)
		sumCU += singleMsg.GetApi().ComputeUnits
	}
	require.Greater(t, sumCU, uint64(0), "member compute_units must sum to > 0, else the equality below is vacuous")
	require.Equal(t, sumCU, chainMessage.GetApi().ComputeUnits, "batch CU must equal the sum of member compute_units")

	requestedBlock, earliestReqBlock := chainMessage.RequestedBlock()
	require.Equal(t, int64(100), requestedBlock)
	require.Equal(t, int64(99), earliestReqBlock)
	relayReply, _, _, err := chainProxy.SendNodeMsg(ctx, chainMessage, nil)
	require.True(t, gotCalled)
	require.NoError(t, err)
	require.NotNil(t, relayReply)
	require.Equal(t, response, string(relayReply.RelayReply.Data))
	defer func() {
		if closeServer != nil {
			closeServer()
		}
	}()
}

func TestTendermintURIRPC(t *testing.T) {
	ctx := context.Background()
	serverHandle := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Handle the incoming request and provide the desired response
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{
			"jsonrpc": "2.0",
			"id": 1,"result": "ok"
		}`)
	})

	chainParser, chainProxy, chainFetcher, closeServer, _, err := CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandle, nil, "../../", nil)
	require.NoError(t, err)
	require.NotNil(t, chainParser)
	require.NotNil(t, chainProxy)
	require.NotNil(t, chainFetcher)
	requestUrl := "tx_search?query=%22recv_packet.packet_src_channel=%27channel-227%27%20AND%20recv_packet.packet_sequence=%271123%27%20%20AND%20recv_packet.packet_dst_channel=%27channel-3%27%22"
	chainMessage, err := chainParser.ParseMsg(requestUrl, nil, "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	nodeMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
	require.True(t, ok)
	params := nodeMessage.GetParams()
	casted, ok := params.(map[string]interface{})
	require.True(t, ok)
	_, ok = casted["query"]
	require.True(t, ok)
	if closeServer != nil {
		closeServer()
	}
}

// A URI request that names no method does not parse (MAG-5267): a GET of the root, with or without
// a query, which the GET handler hands over as "?" and "?height=5", a GET of "//", which it hands
// over as "/?", a GET of a path whose dot segments resolve to the root ("/./", "/x/..", "/%2e",
// "/.?height=5"), which the node would be asked for as the root, and a request with no url and no
// body, as a POST without one is. It is refused as an API the spec does not declare. A URI that names
// a method still parses.
func TestTendermintURIThatNamesNoMethodDoesNotParse(t *testing.T) {
	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	for _, url := range []string{"?", "?height=5", "/?", "", "./?", "x/..?", "%2e?", ".?height=5"} {
		_, err := chainParser.ParseMsg(url, nil, "", nil, extensionslib.ExtensionInfo{})
		require.ErrorIs(t, err, ErrTendermintURINamesNoMethod, "url %q", url)
		require.ErrorIs(t, err, common.APINotSupportedError, "url %q", url)
	}
	_, err = chainParser.ParseMsg("status?", nil, "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
}

// A URI path's dot segments and extra leading slashes are resolved before the method is read, as the
// sender resolves them before it asks the node (MAG-5267). So the router handles the request as the
// method the node is asked for, and the message carries that path to the sender.
func TestTendermintURIParsesAsTheMethodTheNodeIsAskedFor(t *testing.T) {
	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	for _, tc := range []struct{ url, method, uri string }{
		{url: "block?height=5", method: "block", uri: "block?height=5"},
		{url: "x/../block?height=5", method: "block", uri: "block?height=5"},
		{url: "./status?", method: "status", uri: "status"},
		{url: "%2e/status?", method: "status", uri: "status"},
		{url: "/block?height=5", method: "block", uri: "block?height=5"}, // a GET of "//block?height=5"
		// Encoded leading slashes are leading slashes too (MAG-5259): the decoded path's are trimmed.
		{url: "%2Fblock?height=5", method: "block", uri: "block?height=5"},
		{url: "%2f%2F/status?", method: "status", uri: "status"},
	} {
		chainMessage, err := chainParser.ParseMsg(tc.url, nil, "", nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, tc.url)
		require.Equal(t, tc.method, chainMessage.GetApi().Name, tc.url)
		message, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
		require.True(t, ok, tc.url)
		uri, fromURI := message.URIRequest()
		require.True(t, fromURI, tc.url)
		require.Equal(t, tc.uri, uri, tc.url)
	}
}

// A URI path goes to the node as the client wrote it, an encoded slash included (common.JoinURLPath,
// MAG-5259), when the parser only drops the extra leading slashes the listener hands over: they are
// literal, and the REST listener drops a client's the same way, escapes kept. An encoded leading slash
// or a dot segment is resolved on the decoded path, which then goes decoded, as on REST.
func TestTendermintURIKeepsTheClientsEncodedSlash(t *testing.T) {
	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	for _, tc := range []struct{ url, uri string }{
		{url: "a%2Fb?height=5", uri: "a%2Fb?height=5"},
		{url: "/a%2Fb?height=5", uri: "a%2Fb?height=5"}, // a GET of "//a%2Fb?height=5"
		{url: "/a%2fb?height=5", uri: "a%2fb?height=5"},
		{url: "%2Fa%2Fb?height=5", uri: "a/b?height=5"}, // an encoded leading slash
		{url: "/x/../a%2Fb?height=5", uri: "a/b?height=5"},
	} {
		chainMessage, err := chainParser.ParseMsg(tc.url, nil, "", nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, tc.url)
		message, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
		require.True(t, ok, tc.url)
		uri, fromURI := message.URIRequest()
		require.True(t, fromURI, tc.url)
		require.Equal(t, tc.uri, uri, tc.url)
	}
}

// startTestTendermintListener spins up a TendermintRpcChainListener bound to 127.0.0.1:0
// and returns the listener plus its dynamic address once Serve is ready.
func startTestTendermintListener(t *testing.T, ctx context.Context) (*TendermintRpcChainListener, string) {
	t.Helper()
	return startTestTendermintListenerWithOptions(t, ctx, common.DEFAULT_HEALTH_PATH, nil)
}

// tendermintGetStubReply is what the relay path answers a plain GET with.
const tendermintGetStubReply = `{"jsonrpc":"2.0","id":-1,"result":{"stub":true}}`

// newTendermintGetRelay is the relay path a plain GET reaches: it answers every relay with
// tendermintGetStubReply.
func newTendermintGetRelay() *recordingRelaySender {
	return &recordingRelaySender{send: answering(tendermintGetStubReply)}
}

// startTestTendermintListenerWithOptions serves a listener with its health route on
// healthPath and the given relay sender behind its GET path (nil when a test never
// drives a plain GET: the handler dereferences it).
func startTestTendermintListenerWithOptions(t *testing.T, ctx context.Context, healthPath string, relaySender RelaySender) (*TendermintRpcChainListener, string) {
	t.Helper()
	return startTestTendermintListenerWithSubscriptions(t, ctx, healthPath, relaySender, nil)
}

// startTestTendermintListenerWithSubscriptions also hands the listener a websocket
// subscription manager (nil when a test never reaches the subscription paths).
func startTestTendermintListenerWithSubscriptions(t *testing.T, ctx context.Context, healthPath string, relaySender RelaySender, wsSubscriptionManager WSSubscriptionManager) (*TendermintRpcChainListener, string) {
	t.Helper()
	// ListenToMessages uses the custom rand package which requires initialization.
	// The package-level TestMain (chain_router_test.go) does not call InitRandomSeed,
	// so we do it here. InitRandomSeed is idempotent.
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	endpoint := &routersession.RPCEndpoint{
		NetworkAddress:  "127.0.0.1:0",
		ChainID:         "COS5",
		ApiInterface:    "tendermintrpc",
		HealthCheckPath: healthPath,
	}
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	listener := NewTendermintRpcChainListener(ctx, endpoint, relaySender, alwaysHealthyReporter{}, logger, nil, wsSubscriptionManager)

	cmdFlags := common.ConsumerCmdFlags{}
	go listener.Serve(ctx, cmdFlags)

	// Wait for the listener to bind and report its address.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if addr := listener.GetListeningAddress(); addr != "" {
			return listener, addr
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("tendermint listener never reported a listening address")
	return nil, ""
}

func TestTendermintRpcChainListener_GracefulShutdown_SendsWSCloseFrame_1001(t *testing.T) {
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	listener, addr := startTestTendermintListener(t, serveCtx)

	wsURL := "ws://" + addr + "/websocket"
	client, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	require.NoError(t, err, "WS dial should succeed")
	defer client.Close()

	cancelServe()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	_ = listener.Shutdown(shutdownCtx)

	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, readErr := client.ReadMessage()
	require.Error(t, readErr)
	closeErr, ok := readErr.(*websocket.CloseError)
	require.True(t, ok, "expected *websocket.CloseError, got %T: %v", readErr, readErr)
	require.Equal(t, websocket.CloseGoingAway, closeErr.Code,
		"expected close code 1001 (Going Away), got %d", closeErr.Code)
}

func TestTendermintRpcChainListener_GracefulShutdown_RejectsNewConnectionsAfterShutdown(t *testing.T) {
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	listener, addr := startTestTendermintListener(t, serveCtx)

	cancelServe()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	_ = listener.Shutdown(shutdownCtx)

	// Give the OS a moment to release the listener socket.
	time.Sleep(100 * time.Millisecond)

	// New GET attempts should fail at the connection layer.
	httpClient := &http.Client{Timeout: 2 * time.Second}
	resp, err := httpClient.Get("http://" + addr + "/")
	if err == nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err, "GET after Shutdown should fail with connection error")
}

// Same as the jsonrpc listener: the bare endpoint URL upgrades. Tendermint's
// URI-style GETs are unaffected — they carry no upgrade header and still reach
// the relay handler.
func TestTendermintRpcChainListener_WebSocketUpgradesOnAnyPath(t *testing.T) {
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	_, addr := startTestTendermintListener(t, serveCtx)

	for _, path := range []string{"/", "/ws", "/websocket", "/provider@dapp"} {
		client, resp, err := websocket.DefaultDialer.Dial("ws://"+addr+path, nil)
		require.NoError(t, err, "WS dial on %q should upgrade", path)
		require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode, "path %q", path)
		_ = client.Close()
	}
}

// Same shadowing as the jsonrpc listener: the health route is registered first and
// never handed an upgrade on, so with health-check-path "/" the bare URL answered
// with a health body. An upgrade wins on the health path; a plain GET there is
// still the health check.
func TestTendermintRpcChainListener_WebSocketUpgradesOnTheHealthPath(t *testing.T) {
	for _, healthPath := range []string{"/", common.DEFAULT_HEALTH_PATH} {
		t.Run(healthPath, func(t *testing.T) {
			serveCtx, cancelServe := context.WithCancel(context.Background())
			defer cancelServe()
			_, addr := startTestTendermintListenerWithOptions(t, serveCtx, healthPath, newTendermintGetRelay())

			client, resp, err := websocket.DefaultDialer.Dial("ws://"+addr+healthPath, nil)
			require.NoError(t, err, "an upgrade on the health path must be served as a websocket")
			require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
			_ = client.Close()

			httpClient := &http.Client{Timeout: 2 * time.Second}
			healthResp, err := httpClient.Get("http://" + addr + healthPath)
			require.NoError(t, err)
			defer healthResp.Body.Close()
			body, err := io.ReadAll(healthResp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, healthResp.StatusCode, "a plain GET on the health path is still the health check")
			require.Equal(t, "Health status OK", string(body))
		})
	}
}

// The catch-all sits in front of the URI-style GET path this listener serves, so
// the one property the change must keep is that a plain GET still reaches the relay
// path with its path and query intact, while an upgrade on the same path never does.
func TestTendermintRpcChainListener_PlainGetReachesTheRelayPath(t *testing.T) {
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	stub := newTendermintGetRelay()
	_, addr := startTestTendermintListenerWithOptions(t, serveCtx, common.DEFAULT_HEALTH_PATH, stub)

	httpClient := &http.Client{Timeout: 2 * time.Second}
	resp, err := httpClient.Get("http://" + addr + "/status?height=7")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.JSONEq(t, tendermintGetStubReply, string(body), "the relay path's reply must reach the caller")
	require.Equal(t, []string{"status?height=7"}, stub.sentURLs(), "the relay path must see the path and query the client sent")

	client, wsResp, err := websocket.DefaultDialer.Dial("ws://"+addr+"/status", nil)
	require.NoError(t, err, "an upgrade on a query path is still a websocket")
	require.Equal(t, http.StatusSwitchingProtocols, wsResp.StatusCode)
	_ = client.Close()
	require.Len(t, stub.sentURLs(), 1, "an upgrade must never reach the relay path")
}

// newTendermintParsingRelaySender parses every request with a real Tendermint parser.
func newTendermintParsingRelaySender(t *testing.T) *recordingRelaySender {
	t.Helper()
	parser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	return &recordingRelaySender{parser: parser}
}

// unsubscribeAllRecorder is the slice of WSSubscriptionManager an unsubscribe_all uses.
// It counts the client's own unsubscribe_all calls (they carry the request's metrics;
// the cleanup when the connection closes passes none) and answers them with err.
type unsubscribeAllRecorder struct {
	err   error
	mu    sync.Mutex
	calls int
}

func (m *unsubscribeAllRecorder) StartSubscription(ctx context.Context, protocolMessage ProtocolMessage, dappID, consumerIp, webSocketConnectionUniqueId string, metricsData *metrics.RelayMetrics) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	return nil, nil, errors.New("not used")
}

func (m *unsubscribeAllRecorder) Unsubscribe(ctx context.Context, protocolMessage ProtocolMessage, dappID, consumerIp, webSocketConnectionUniqueId string, metricsData *metrics.RelayMetrics) ([]byte, error) {
	return nil, errors.New("not used")
}

func (m *unsubscribeAllRecorder) UnsubscribeAll(ctx context.Context, dappID, consumerIp, webSocketConnectionUniqueId string, metricsData *metrics.RelayMetrics) error {
	if metricsData == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	return m.err
}

func (m *unsubscribeAllRecorder) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// MAG-4064: an unsubscribe_all sent over the router's websocket gets a reply under the
// caller's id: the empty result a Tendermint node answers with, or a JSON-RPC error when
// the teardown fails. It used to get nothing, and the client waited out its own timeout.
// A notification still gets no reply, and a one-element batch is answered with an array.
func TestTendermintRpcChainListener_UnsubscribeAllReplies(t *testing.T) {
	const (
		withID       = `{"jsonrpc":"2.0","id":99,"method":"unsubscribe_all","params":{}}`
		notification = `{"jsonrpc":"2.0","method":"unsubscribe_all","params":{}}`
	)
	for _, tc := range []struct {
		name       string
		managerErr error
		requests   []string // sent in order
		want       string   // the first frame the client reads
		calls      int
	}{
		{
			name:     "teardown succeeds",
			requests: []string{withID},
			want:     `{"jsonrpc":"2.0","id":99,"result":{}}`,
			calls:    1,
		},
		{
			name:       "teardown fails",
			managerErr: errors.New("teardown failed"),
			requests:   []string{withID},
			want:       `{"jsonrpc":"2.0","id":99,"error":{"code":-32603,"message":"Internal error","data":"unsubscribe_all failed"}}`,
			calls:      1,
		},
		{
			// The notification is torn down but not answered, so the first frame back
			// is the reply to the request sent after it.
			name:     "notification gets no reply",
			requests: []string{notification, withID},
			want:     `{"jsonrpc":"2.0","id":99,"result":{}}`,
			calls:    2,
		},
		{
			name:     "one-element batch gets an array",
			requests: []string{`[{"jsonrpc":"2.0","id":7,"method":"unsubscribe_all","params":{}}]`},
			want:     `[{"jsonrpc":"2.0","id":7,"result":{}}]`,
			calls:    1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serveCtx, cancelServe := context.WithCancel(context.Background())
			defer cancelServe()
			manager := &unsubscribeAllRecorder{err: tc.managerErr}
			listener, addr := startTestTendermintListenerWithSubscriptions(t, serveCtx, common.DEFAULT_HEALTH_PATH, newTendermintParsingRelaySender(t), manager)
			t.Cleanup(func() {
				shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelShutdown()
				_ = listener.Shutdown(shutdownCtx)
			})

			client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/websocket", nil)
			require.NoError(t, err)
			defer client.Close()

			for _, request := range tc.requests {
				require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(request)))
			}
			_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, reply, err := client.ReadMessage()
			require.NoError(t, err, "unsubscribe_all got no reply")
			require.JSONEq(t, tc.want, string(reply))
			require.Equal(t, tc.calls, manager.callCount(), "each of the client's unsubscribe_all requests reaches the subscription manager once")
		})
	}
}

// The REST and JSON-RPC proxies run a transport failure through HandleNodeError, so the router sees a
// coded, retryable RouterError; the Tendermint URI proxy returned the raw *url.Error (MAG-4278).
func TestTendermintSendURI_ClassifiesTransportErrorsLikeTheOtherProxies(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	parser, err := NewChainParser(spectypes.APIInterfaceTendermintRPC)
	require.NoError(t, err)
	parser.SetSpec(spec)
	chainMessage, err := parser.ParseMsg("status", nil, "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)

	cp := &tendermintRpcChainProxy{JrpcChainProxy: JrpcChainProxy{
		BaseChainProxy: BaseChainProxy{NodeUrl: common.NodeUrl{Url: "http://127.0.0.1:1"}, ErrorHandler: &nodeErrorHandler{transport: common.TransportJsonRPC}},
		conn:           &chainproxy.Connector{},
	}}
	_, err = cp.SendURI(context.Background(), &rpcInterfaceMessages.TendermintrpcMessage{Path: "status"}, chainMessage)
	require.Error(t, err)
	require.ErrorIs(t, err, common.RouterErrorConnectionRefused, "the URI path must hand back the same coded error the REST proxy produces, not the raw *url.Error")
}

// TestCheckResponseErrorForTendermintBatch_SeesTheAppErrorASingleReplySees calls the classifier
// directly, so it stays green if newBatchChainMessage is pointed back at the JSON-RPC walker. This
// pins the wiring: a batch the Tendermint parser built classifies an element's
// result.response.{code,log} app error as a single reply does (MAG-4278).
func TestTendermintBatchParsedMessage_SeesTheAppErrorASingleReplySees(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	parser, err := NewChainParser(spectypes.APIInterfaceTendermintRPC)
	require.NoError(t, err)
	parser.SetSpec(spec)

	batch := `[{"jsonrpc":"2.0","id":1,"method":"abci_query","params":{"path":"/cosmos.auth.v1beta1.Query/Account","data":"0a"}},{"jsonrpc":"2.0","id":2,"method":"abci_query","params":{"path":"/cosmos.auth.v1beta1.Query/Account","data":"0b"}}]`
	chainMessage, err := parser.ParseMsg("", []byte(batch), "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.True(t, chainMessage.IsBatch())

	appError := `{"jsonrpc":"2.0","id":%d,"result":{"response":{"code":22,"log":"account not found"}}}`
	hasErr, msg := chainMessage.CheckResponseError([]byte("["+fmt.Sprintf(appError, 1)+","+fmt.Sprintf(appError, 2)+"]"), http.StatusOK)
	require.True(t, hasErr, "every element is an app error, so the batch is a node error as each element is alone")
	require.Contains(t, msg, "account not found")

	clean := `{"jsonrpc":"2.0","id":2,"result":{"response":{"code":0,"value":"AQ=="}}}`
	// A successful sibling no longer masks the fault (Part I R-O; MAG-5248 item 8): the batch is read
	// element by element by its sender, where an abci_query's application no is an answer.
	hasErr, _ = chainMessage.CheckResponseError([]byte("["+fmt.Sprintf(appError, 1)+","+clean+"]"), http.StatusOK)
	require.True(t, hasErr, "a successful sibling does not mask the fault")
}
