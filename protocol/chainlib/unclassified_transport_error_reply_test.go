package chainlib

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// brokenPipeOnAPost is the error net/http returns when the node's end closed the connection while
// the router was still writing a POST: a write on a socket, naming both its ends. No row classifies
// it, so it carries no client-facing verdict and the listener builds the reply from its text.
func brokenPipeOnAPost() error {
	return fmt.Errorf("http request failed: %w", &url.Error{Op: "Post", URL: "https://node.example.com/v2/SECRETKEY", Err: &net.OpError{
		Op: "write", Net: "tcp",
		Source: &net.TCPAddr{IP: net.ParseIP("10.42.1.188"), Port: 58708},
		Addr:   &net.TCPAddr{IP: net.ParseIP("203.0.113.7"), Port: 443},
		Err:    os.NewSyscallError("write", syscall.EPIPE),
	}})
}

// MAG-5200: an error no row classifies reaches the caller with no address in it on every HTTP
// listener: not the router's own pod address, not the node's IP, host or key. The kind of failure
// stays, and the full text is in the router's log under the reply's guid.
func TestListeners_AnUnclassifiedTransportErrorNamesNoAddress(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	jsonRPCBody := `{"jsonrpc":"2.0","id":42,"method":"eth_blockNumber","params":[]}`
	requests := []struct {
		name, apiInterface, method, path, body string
	}{
		{"jsonrpc POST", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", jsonRPCBody},
		{"tendermintrpc POST", spectypes.APIInterfaceTendermintRPC, http.MethodPost, "/", jsonRPCBody},
		{"tendermintrpc GET", spectypes.APIInterfaceTendermintRPC, http.MethodGet, "/status", ""},
		{"rest GET", spectypes.APIInterfaceRest, http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/latest", ""},
		{"rest POST", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/simulate", `{"tx":1}`},
		{"graphql POST", spectypes.APIInterfaceGraphQL, http.MethodPost, "/graphql", `{"query":"{ chainIdentifier }"}`},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	relay := &recordingRelaySender{send: answeringWith(nil, brokenPipeOnAPost())}
	addrs := map[string]string{}
	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL} {
		addrs[apiInterface] = serveGoldenListener(t, ctx, apiInterface, relay)
	}
	for _, req := range requests {
		t.Run(req.name, func(t *testing.T) {
			var body io.Reader
			if req.body != "" {
				body = strings.NewReader(req.body)
			}
			httpReq, err := http.NewRequestWithContext(ctx, req.method, "http://"+addrs[req.apiInterface]+req.path, body)
			require.NoError(t, err)
			httpReq.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(httpReq)
			require.NoError(t, err)
			respBody, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			text := string(respBody)
			for _, leak := range []string{"10.42.1.188", "58708", "203.0.113.7", "node.example.com", "SECRETKEY"} {
				require.NotContains(t, text, leak, "the reply names no address")
			}
			if req.apiInterface == spectypes.APIInterfaceRest {
				// MAG-5255: REST's own reply is Part I's envelope, one fixed sentence with no transport
				// text, so it names no failure kind either. A provider attempt whose connection broke
				// is no provider answering: 502 NO_PROVIDER_ANSWER.
				require.Equal(t, http.StatusBadGateway, resp.StatusCode, text)
				require.Equal(t, "No provider answered this request.", requireRESTRouterReply(t, respBody, resp.Header.Get(common.GUID_HEADER_NAME), RouterReplyNoProviderAnswer))
				for _, transport := range []string{"broken pipe", "write tcp", "http request failed"} {
					require.NotContains(t, text, transport, "the reply names no transport text")
				}
				return
			}
			require.Contains(t, text, "broken pipe", "the kind of failure stays")
			require.Regexp(t, `(?i)guid`, text, "the reply carries the guid the full text is logged under")
		})
	}
}
