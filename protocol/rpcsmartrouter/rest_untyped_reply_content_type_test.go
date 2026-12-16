package rpcsmartrouter

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// untypedReplyPath is a read COSMOSHUB's REST GET collection lists.
	untypedReplyPath = "/cosmos/bank/v1beta1/supply"
	// untypedReplyPostPath is a read COSMOSHUB's REST POST collection lists.
	untypedReplyPostPath = "/cosmos/tx/v1beta1/simulate"
)

// untypedNodeReply is one answer of the test's node: a status, a body and the headers it names. A
// header with the value "" is sent with no value; a Content-Type the reply does not list is not
// sent at all.
type untypedNodeReply struct {
	status  int
	body    string
	headers map[string]string
}

// TestRESTListener_UntypedNodeReplyIsLabelledByItsBody sends requests through the real REST
// listener, the router's parser and session selection, and the direct REST sender, to a node that
// answers with no Content-Type, as an Arweave node answers /tx_anchor (a bare hash), a pending
// /tx/{id} (202 "Pending") and /chunk2/{offset} (binary). The client reads the type of the body it
// got: JSON for JSON, text for text, a byte stream for bytes, and none for an empty body
// (MAG-6399). So it does for a node error forwarded as it came (a 400, a 429) and for a failed
// relay's reply (a 503), on the POST route as on the others. A Content-Type with no value names no
// type, and Content-Encoding: identity no encoding. A type the node does name goes back as it came.
func TestRESTListener_UntypedNodeReplyIsLabelledByItsBody(t *testing.T) {
	rand.InitRandomSeed()
	const (
		jsonType   = "application/json; charset=utf-8"
		textType   = "text/plain; charset=utf-8"
		binaryType = "application/octet-stream"
		binary     = "\x04\x00\x00\x28\xb5\xaa\x4f"
		// brotli is a body under Content-Encoding: br, which the sender does not decode.
		brotli = "\x1b\x03\x00\xf8"
	)
	typed := func(contentType string) map[string]string {
		return map[string]string{"Content-Type": contentType}
	}
	encoded := func(coding string) map[string]string {
		return map[string]string{"Content-Encoding": coding}
	}
	replies := map[string]untypedNodeReply{
		"json":         {status: http.StatusOK, body: `{"network":"arweave.N.1","height":2063190}`},
		"number":       {status: http.StatusOK, body: `2063190`},
		"hash":         {status: http.StatusOK, body: `CHzJ_5SdW7eWGArrdOolZNi-NQ6NhQ8USRFHIy0t`},
		"pending":      {status: http.StatusAccepted, body: `Pending`},
		"empty":        {status: http.StatusAccepted},
		"binary":       {status: http.StatusOK, body: binary},
		"400-text":     {status: http.StatusBadRequest, body: `size_must_be_an_integer`},
		"429-text":     {status: http.StatusTooManyRequests, body: `too many requests`},
		"503-text":     {status: http.StatusServiceUnavailable, body: `node is joining the network`},
		"503-json":     {status: http.StatusServiceUnavailable, body: `{"error":"not_joined"}`},
		"503-binary":   {status: http.StatusServiceUnavailable, body: binary},
		"typed-csv":    {status: http.StatusOK, body: `a,b`, headers: typed("text/csv")},
		"typed-as-txt": {status: http.StatusOK, body: `{"a":1}`, headers: typed("text/plain")},
		"503-typed":    {status: http.StatusServiceUnavailable, body: `<html></html>`, headers: typed("text/html")},
		// A Content-Type header with no value.
		"valueless-type-json":     {status: http.StatusOK, body: `{"height":2063190}`, headers: typed("")},
		"valueless-type-text":     {status: http.StatusOK, body: `Pending`, headers: typed("")},
		"valueless-type-empty":    {status: http.StatusAccepted, headers: typed("")},
		"503-valueless-type-json": {status: http.StatusServiceUnavailable, body: `{"error":"not_joined"}`, headers: typed("")},
		"identity":                {status: http.StatusOK, body: `Pending`, headers: encoded("identity")},
		"encoded":                 {status: http.StatusOK, body: brotli, headers: encoded("br")},
		"503-encoded":             {status: http.StatusServiceUnavailable, body: brotli, headers: encoded("br")},
	}
	cases := []struct {
		reply  string
		method string
		want   []string
		// wantEncoding is the Content-Encoding the client reads; nil for none.
		wantEncoding []string
	}{
		{reply: "json", method: http.MethodGet, want: []string{jsonType}},
		{reply: "number", method: http.MethodGet, want: []string{jsonType}},
		{reply: "hash", method: http.MethodGet, want: []string{textType}},
		{reply: "pending", method: http.MethodGet, want: []string{textType}},
		{reply: "empty", method: http.MethodGet, want: nil},
		{reply: "binary", method: http.MethodGet, want: []string{binaryType}},
		{reply: "400-text", method: http.MethodGet, want: []string{textType}},
		{reply: "503-text", method: http.MethodGet, want: []string{textType}},
		{reply: "503-json", method: http.MethodGet, want: []string{jsonType}},
		{reply: "503-binary", method: http.MethodGet, want: []string{binaryType}},
		{reply: "typed-csv", method: http.MethodGet, want: []string{"text/csv"}},
		{reply: "typed-as-txt", method: http.MethodGet, want: []string{"text/plain"}},
		{reply: "503-typed", method: http.MethodGet, want: []string{"text/html"}},
		{reply: "hash", method: http.MethodHead, want: []string{textType}},
		// The POST route is a handler of its own.
		{reply: "json", method: http.MethodPost, want: []string{jsonType}},
		{reply: "hash", method: http.MethodPost, want: []string{textType}},
		{reply: "503-text", method: http.MethodPost, want: []string{textType}},
		{reply: "valueless-type-json", method: http.MethodGet, want: []string{jsonType}},
		{reply: "valueless-type-text", method: http.MethodGet, want: []string{textType}},
		{reply: "valueless-type-empty", method: http.MethodGet, want: nil},
		{reply: "503-valueless-type-json", method: http.MethodGet, want: []string{jsonType}},
		{reply: "identity", method: http.MethodGet, want: []string{textType}, wantEncoding: []string{"identity"}},
		// An encoded body is not read: it keeps the listener's type, and the client is told the encoding.
		{reply: "encoded", method: http.MethodGet, want: []string{jsonType}, wantEncoding: []string{"br"}},
		// A failed relay's reply carries no Content-Encoding of the node's, so its bytes are read as
		// they are.
		{reply: "503-encoded", method: http.MethodGet, want: []string{binaryType}},
		{reply: "429-text", method: http.MethodGet, want: []string{textType}},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	parser, _, _, closeServer, endpoint, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reply, known := replies[r.URL.Query().Get("reply")]
			if !assert.True(t, known, "the node was asked for %q", r.URL.RawQuery) {
				w.WriteHeader(http.StatusTeapot)
				return
			}
			// net/http reads a type off the body it is given unless the header is set, nil included.
			w.Header()["Content-Type"] = nil
			for name, value := range reply.headers {
				w.Header()[name] = []string{value}
			}
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		}), nil, "../../", nil)
	require.NoError(t, err)
	defer closeServer()

	conn, err := routersession.NewDirectRPCConnection(ctx, endpoint.NodeUrls[0], 5, spectypes.APIInterfaceRest)
	require.NoError(t, err)
	defer conn.Close()
	provider := routersession.NewConsumerSessionWithProvider("rest-upstream", []*routersession.Endpoint{{
		NetworkAddress: endpoint.NodeUrls[0].Url, Enabled: true,
		DirectConnections: []routersession.DirectRPCConnection{conn},
	}}, 100000, 1, 1)
	provider.StaticProvider = true
	sessionManager, rpcEndpoint := createTestSessionManager("COSMOSHUB", spectypes.APIInterfaceRest)
	rpcEndpoint.NetworkAddress = "127.0.0.1:0"
	require.NoError(t, sessionManager.UpdateAllProviders(1,
		map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	server := &RPCSmartRouterServer{
		chainParser: parser, sessionManager: sessionManager, listenEndpoint: rpcEndpoint,
		rpcSmartRouterLogs: logs,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
	}
	listener := chainlib.NewRestChainListener(ctx, rpcEndpoint, server, nil, logs)
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		listener.Serve(ctx, common.ConsumerCmdFlags{})
	}()
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		defer shutdownCancel()
		assert.NoError(t, listener.Shutdown(shutdownCtx))
		select {
		case <-listenerDone:
		case <-shutdownCtx.Done():
			t.Error("REST listener did not stop")
		}
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, time.Second, time.Millisecond)

	for _, tc := range cases {
		t.Run(tc.method+" "+tc.reply, func(t *testing.T) {
			node := replies[tc.reply]
			path, requestBody := untypedReplyPath, io.Reader(nil)
			if tc.method == http.MethodPost {
				path, requestBody = untypedReplyPostPath, strings.NewReader(`{"tx_bytes":"AA=="}`)
			}
			req, err := http.NewRequestWithContext(ctx, tc.method, "http://"+listener.GetListeningAddress()+path+"?reply="+tc.reply, requestBody)
			require.NoError(t, err)
			if requestBody != nil {
				req.Header.Set("Content-Type", "application/json")
			}
			response, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, node.status, response.StatusCode, "body: %q", body)
			if tc.method != http.MethodHead {
				require.Equal(t, node.body, string(body), "the body goes back as the node sent it")
			}
			require.Equal(t, tc.want, response.Header.Values("Content-Type"))
			require.Equal(t, tc.wantEncoding, response.Header.Values("Content-Encoding"))
		})
	}
}
