package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// ethWriteInTraceSpec is ETH1's spec with eth_sendRawTransaction moved from the base collection into
// the trace add-on's, the way a chain that serves its EVM API as an add-on declares its write: a
// write that needs the add-on.
func ethWriteInTraceSpec(t *testing.T) spectypes.Spec {
	t.Helper()
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "ETH1")
	require.NoError(t, err)
	spec.AverageBlockTime = 50
	var write *spectypes.Api
	var trace *spectypes.ApiCollection
	for _, collection := range spec.ApiCollections {
		if collection.CollectionData.ApiInterface != spectypes.APIInterfaceJsonRPC {
			continue
		}
		switch collection.CollectionData.AddOn {
		case "":
			for i, api := range collection.Apis {
				if api.Name == "eth_sendRawTransaction" {
					write = api
					collection.Apis = slices.Delete(slices.Clone(collection.Apis), i, i+1)
					break
				}
			}
		case "trace":
			trace = collection
		}
	}
	require.NotNil(t, write)
	require.NotNil(t, trace)
	write.Category.Stateful = common.CONSISTENCY_SELECT_ALL_PROVIDERS
	trace.Apis = append(slices.Clone(trace.Apis), write)
	return spec
}

const (
	addOnRead   = `{"jsonrpc":"2.0","id":1,"method":"trace_get","params":["0x5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6",["0x0"]]}`
	addOnWrite  = `{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
	baseWrite   = `{"jsonrpc":"2.0","id":3,"method":"eth_sendTransaction","params":[{"from":"0x1111111111111111111111111111111111111111","to":"0x2222222222222222222222222222222222222222"}]}`
	baseRead    = `{"jsonrpc":"2.0","id":4,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]}`
	addOnWrite2 = `{"jsonrpc":"2.0","id":5,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
)

// A batch that holds a write takes an add-on only when every write in it needs that add-on
// (MAG-5953, MAG-6398). One write that does not need it gets the batch refused, whether or not
// another write in it needs the add-on. Reads alone, a single request and a batch that needs no
// add-on are sent as before.
func TestRefusesWriteBatchForAddOn_SentOnlyWhenEveryWriteNeedsTheAddOn(t *testing.T) {
	parser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	parser.SetSpec(ethWriteInTraceSpec(t))
	rpcss := &RPCSmartRouterServer{chainParser: parser, listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}}

	// The writes as the parser reads them alone: two need the add-on, the other none.
	for request, addon := range map[string]string{addOnWrite: "trace", addOnWrite2: "trace", baseWrite: ""} {
		write, err := parser.ParseMsg("", []byte(request), http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		require.EqualValues(t, common.CONSISTENCY_SELECT_ALL_PROVIDERS, chainlib.GetStateful(write), request)
		require.Equal(t, addon, chainlib.GetAddon(write), request)
	}

	for _, c := range []struct {
		name, body string
		refused    bool
	}{
		{"refused: a request that needs an add-on beside a write that needs none", "[" + addOnRead + "," + baseWrite + "]", true},
		{"refused: a write that needs the add-on beside a write that needs none", "[" + addOnWrite + "," + baseWrite + "]", true},
		{"refused: a write that needs none first, then a write that needs the add-on", "[" + baseWrite + "," + addOnWrite + "]", true},
		{"refused: a request and a write that need the add-on beside a write that needs none", "[" + addOnRead + "," + addOnWrite + "," + baseWrite + "]", true},
		{"sent: a write that needs the add-on beside a request that needs it", "[" + addOnRead + "," + addOnWrite + "]", false},
		{"sent: every write needs the add-on", "[" + addOnWrite + "," + addOnRead + "," + addOnWrite2 + "]", false},
		{"sent: a write that needs the add-on beside a read that needs none", "[" + addOnWrite + "," + baseRead + "]", false},
		{"sent: reads only, one of them needing an add-on", "[" + addOnRead + "," + baseRead + "]", false},
		{"sent: a request that needs an add-on alone", addOnRead, false},
		{"sent: a write that needs an add-on alone", addOnWrite, false},
		{"sent: a batch of writes that need no add-on", "[" + baseWrite + "," + baseWrite + "]", false},
		{"sent: a read and a write that need no add-on", "[" + baseRead + "," + baseWrite + "]", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			protocolMessage, err := rpcss.ParseRelay(context.Background(), "", c.body, http.MethodPost, "", "", nil)
			require.NoError(t, err)
			require.Equal(t, c.refused, rpcss.refusesWriteBatchForAddOn(protocolMessage))
		})
	}

	// Through the real listener. No upstream here serves the add-on, so a batch that is routed is
	// answered NO_PROVIDERS, and one that is refused REQUEST_REFUSED; neither reaches an upstream.
	send := func(t *testing.T, body string) (failedReplyClientRead, []routerWriteReply) {
		t.Helper()
		if !rand.Initialized() {
			rand.InitRandomSeed()
		}
		shortWriteBudget(t)
		var hits atomic.Int64
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(upstream.Close)
		iface := failedReplyInterface{
			name: "jsonrpc batch", chainID: "ETH1", apiInterface: spectypes.APIInterfaceJsonRPC, method: http.MethodPost, path: "/",
			body: body, jsonRpcShape: true,
			parser: func(t *testing.T) chainlib.ChainParser {
				t.Helper()
				parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC,
					http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), nil, "../../", nil)
				require.NoError(t, err)
				if closeServer != nil {
					t.Cleanup(closeServer)
				}
				parser.SetSpec(ethWriteInTraceSpec(t))
				return parser
			},
		}
		read := startFailedReplyRouter(t, iface, upstream.URL)()
		time.Sleep(100 * time.Millisecond)
		require.Equal(t, http.StatusOK, read.status, read.body)
		require.Equal(t, "-, "+writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "one value per request, - for the read: %s", read.body)
		var replies []routerWriteReply
		require.NoError(t, json.Unmarshal([]byte(read.body), &replies), read.body)
		require.Zero(t, hits.Load(), "no upstream is asked")
		return read, replies
	}

	t.Run("through the listener: every write needs the add-on, routed", func(t *testing.T) {
		read, replies := send(t, "["+addOnRead+","+addOnWrite+"]")
		require.Len(t, replies, 2)
		for _, reply := range replies {
			require.Equal(t, chainlib.RouterReplyNoProviders.Code, reply.Error.Code, read.body)
		}
	})
	t.Run("through the listener: a write that needs the add-on beside one that needs none, refused", func(t *testing.T) {
		read, replies := send(t, "["+addOnWrite+","+baseWrite+"]")
		require.Len(t, replies, 2)
		for i, id := range []string{`2`, `3`} {
			require.JSONEq(t, id, string(replies[i].ID), read.body)
			require.Equal(t, chainlib.RouterReplyRequestRefused.Code, replies[i].Error.Code, read.body)
			require.Equal(t, writeOutcomeNotSent, replies[i].Error.Data["write_outcome"], read.body)
			require.Equal(t, "This batch holds a write and a request that needs an add-on: send the transaction in its own request - this transaction was not sent.", replies[i].Error.Message)
		}
	})
}
