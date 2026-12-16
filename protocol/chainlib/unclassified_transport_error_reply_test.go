package chainlib

import (
	"context"
	"crypto/tls"
	"crypto/x509"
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

// certificateForAnotherName is the error net/http returns when the node's certificate names other
// hosts than the one the router dialled: Go's certificate check names the node's host on its own,
// with no scheme in front of it, and the certificate's own names. No row classifies it either.
func certificateForAnotherName() error {
	return fmt.Errorf("http request failed: %w", &url.Error{Op: "Post", URL: "https://node.example.com/v2/SECRETKEY", Err: &tls.CertificateVerificationError{
		Err: x509.HostnameError{Certificate: &x509.Certificate{DNSNames: []string{"*.other-vendor.net", "other-vendor.net"}}, Host: "node.example.com"},
	}})
}

// MAG-5200, MAG-6084: an error no row classifies reaches the caller with no address in it on
// every HTTP listener: not the router's own pod address, not the node's IP, host or key, and not
// the names of a certificate. The kind of failure stays on GraphQL only: REST (MAG-5255), JSON-RPC
// and Tendermint RPC (MAG-5247) answer with one fixed sentence and no transport text, and the full
// text is in the router's log under the reply's guid.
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
	failures := []struct {
		name  string
		err   error
		leaks []string
		kind  string
	}{
		{"broken pipe", brokenPipeOnAPost(), []string{"10.42.1.188", "58708", "203.0.113.7", "node.example.com", "SECRETKEY"}, "broken pipe"},
		{"certificate for another name", certificateForAnotherName(), []string{"node.example.com", "other-vendor.net", "SECRETKEY"}, "certificate is valid for"},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, failure := range failures {
		relay := &recordingRelaySender{send: answeringWith(nil, failure.err)}
		addrs := map[string]string{}
		for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL} {
			addrs[apiInterface] = serveGoldenListener(t, ctx, apiInterface, relay)
		}
		for _, req := range requests {
			t.Run(failure.name+"/"+req.name, func(t *testing.T) {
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
				for _, leak := range failure.leaks {
					require.NotContains(t, text, leak, "the reply names no address")
				}
				if req.apiInterface == spectypes.APIInterfaceRest {
					// MAG-5255: REST's own reply is Part I's envelope, one fixed sentence with no transport
					// text, so it names no failure kind either. A provider attempt whose connection broke,
					// or whose node showed a certificate for other names, is no provider answering: 502
					// NO_PROVIDER_ANSWER.
					require.Equal(t, http.StatusBadGateway, resp.StatusCode, text)
					require.Equal(t, "No provider answered this request.", requireRESTRouterReply(t, respBody, resp.Header.Get(common.GUID_HEADER_NAME), RouterReplyNoProviderAnswer))
					for _, transport := range []string{failure.kind, "write tcp", "http request failed", "x509"} {
						require.NotContains(t, text, transport, "the reply names no transport text")
					}
					return
				}
				if req.apiInterface == spectypes.APIInterfaceJsonRPC || req.apiInterface == spectypes.APIInterfaceTendermintRPC {
					// MAG-5247: the router's own JSON-RPC error, the same rule as REST's: 502
					// NO_PROVIDER_ANSWER, one sentence, no transport text, the guid of Router-Guid.
					require.Equal(t, http.StatusBadGateway, resp.StatusCode, text)
					wantID := "42"
					if req.method == http.MethodGet {
						wantID = "-1"
					}
					require.Equal(t, "No provider answered this request.", requireJSONRPCRouterReply(t, resp.Header, respBody, wantID, RouterReplyNoProviderAnswer))
					for _, transport := range []string{failure.kind, "write tcp", "http request failed", "x509"} {
						require.NotContains(t, text, transport, "the reply names no transport text")
					}
					return
				}
				require.Contains(t, text, failure.kind, "the kind of failure stays")
				require.Regexp(t, `(?i)guid`, text, "the reply carries the guid the full text is logged under")
			})
		}
	}
}
