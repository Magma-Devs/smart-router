package chainlib

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// checkReplyNode serves one answer to every request. It gzips the answer when the request accepts
// gzip and compress is set.
func checkReplyNode(t *testing.T, status int, answer string, compress bool) string {
	t.Helper()
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, err := zw.Write([]byte(answer))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", common.JSONContentType)
		body := []byte(answer)
		if compress && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			body = zipped.Bytes()
		}
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}))
	t.Cleanup(node.Close)
	return node.URL
}

// checkRequest is a request one of the router's own checks sends on an interface, and an answer of
// size bytes to it.
type checkRequest struct {
	name, chain, iface string
	path, body, method string
	answer             func(size int) string
}

func checkRequests() []checkRequest {
	grown := func(prefix, suffix string) func(size int) string {
		return func(size int) string {
			return prefix + strings.Repeat("a", size-len(prefix)-len(suffix)) + suffix
		}
	}
	rpc := grown(`{"jsonrpc":"2.0","id":1,"result":"`, `"}`)
	return []checkRequest{
		{"jsonrpc", "ETH1", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`, http.MethodPost, rpc},
		{"rest", "APT1", spectypes.APIInterfaceRest, "/", "", http.MethodGet, grown(`{"chain_id":"`, `"}`)},
		{"tendermintrpc", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`, "", rpc},
		{"tendermintrpc uri", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "status", "", "", rpc},
		{"graphql", "SUI", spectypes.APIInterfaceGraphQL, "", `{"query":"{ chainIdentifier }"}`, http.MethodPost, grown(`{"data":{"chainIdentifier":"`, `"}}`)},
	}
}

// send asks the node at nodeURL through the proxies the router's checks are sent with.
func (r checkRequest) send(t *testing.T, nodeURL string) (*RelayReplyWrapper, error) {
	t.Helper()
	var spec spectypes.Spec
	if r.iface == spectypes.APIInterfaceGraphQL {
		spec = loadSuiSpec(t, r.chain)
	} else {
		var err error
		spec, _, err = fixture.LoadSpec("../../", r.chain, r.iface)
		require.NoError(t, err)
	}
	parser, err := NewChainParser(r.iface)
	require.NoError(t, err)
	parser.SetSpec(spec)
	endpoint := routersession.RPCProviderEndpoint{ChainID: r.chain, ApiInterface: r.iface, NodeUrls: []common.NodeUrl{{Url: nodeURL}}}
	proxy, err := GetChainRouter(context.Background(), 1, &endpoint, parser)
	require.NoError(t, err)
	msg, err := parser.ParseMsg(r.path, []byte(r.body), r.method, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	reply, _, _, err := proxy.SendNodeMsg(context.Background(), msg, nil)
	return reply, err
}

// A node's gzip answer to a check is inflated within the bound a relay's reply has, on every
// interface that asks over HTTP. Past it the answer is not read and the check fails. An answer that
// came uncompressed is read as it was.
func TestACheckReplyIsInflatedWithinTheRelaysBound(t *testing.T) {
	const bound = 64 << 10
	t.Cleanup(common.SwapInflatedReplyBoundForTest(bound))
	for _, request := range checkRequests() {
		t.Run(request.name, func(t *testing.T) {
			reply, err := request.send(t, checkReplyNode(t, http.StatusOK, request.answer(bound), true))
			require.NoError(t, err, "an answer that inflates to the bound")
			require.Contains(t, string(reply.RelayReply.Data), strings.Repeat("a", bound/2))

			_, err = request.send(t, checkReplyNode(t, http.StatusOK, request.answer(bound+1), true))
			require.Error(t, err, "an answer that inflates past the bound")
			require.ErrorContains(t, err, "inflating gzip reply")
			require.Less(t, len(err.Error()), 1<<10, "the error does not carry the answer")

			_, err = request.send(t, checkReplyNode(t, http.StatusOK, request.answer(4*bound), false))
			require.NoError(t, err, "an uncompressed answer past the bound")
		})
	}
}

// A failed answer to a check is inflated within the bound of a relay's failed reply. Past it the
// check fails on the status, without the body.
func TestAFailedCheckReplyIsInflatedWithinTheRelaysBound(t *testing.T) {
	for _, request := range checkRequests() {
		t.Run(request.name, func(t *testing.T) {
			_, err := request.send(t, checkReplyNode(t, http.StatusInternalServerError, request.answer(common.MaxDecodedErrorBodyBytes+1), true))
			require.Error(t, err)
			require.Less(t, len(err.Error()), 1<<10, "the error does not carry the answer")
		})
	}
}

// A check that fails on a long answer quotes a bounded part of it in its error and in the lines it
// logs. A node error that is not method-unknown, and a 5xx, decided nothing about the node (Q156):
// the url is held rather than refused, and the check that says so quotes as little.
func TestACheckQuotesABoundedPartOfTheAnswer(t *testing.T) {
	previous := SkipWebsocketVerificationDefault
	SkipWebsocketVerificationDefault = true // the node has no WebSocket url
	t.Cleanup(func() { SkipWebsocketVerificationDefault = previous })
	filler := strings.Repeat("a", 1<<20)
	for name, tc := range map[string]struct {
		status int
		answer string
		failed string // what a failure of the case says
		limit  int
		held   bool // the check decided nothing: the url is held, not refused
	}{
		"a value that is not the expected one": {http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":"` + filler + `"}`, "expected and received are different", 8 << 10, false},
		"a node error":                         {http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + filler + `"}}`, "failed to parse result", 8 << 10, true},
		"a failed answer that is not JSON":     {http.StatusInternalServerError, filler, "500 Internal Server Error", 72 << 10, true},
	} {
		t.Run(name, func(t *testing.T) {
			var logged bytes.Buffer
			t.Cleanup(utils.SetStdLogger(zerolog.New(&logged)))
			url := checkReplyNode(t, tc.status, tc.answer, false)
			cf := newEthChainFetcherWithRouterErr(t, nil)
			endpoint := routersession.RPCProviderEndpoint{ChainID: cf.endpoint.ChainID, ApiInterface: cf.endpoint.ApiInterface, NodeUrls: []common.NodeUrl{{Url: url}}}
			router, err := GetChainRouter(context.Background(), 1, &endpoint, cf.chainParser)
			require.NoError(t, err)
			cf.chainRouter, cf.endpoint = router, &endpoint

			results, err := cf.ValidateReport(context.Background())
			require.Len(t, results, 1)
			texts := []string{results[0].LatestBlockError, results[0].Error, results[0].Refusal, results[0].Undecided}
			if tc.held {
				require.NoError(t, err, "the url is held, not refused")
				require.NotEmpty(t, results[0].Undecided)
			} else {
				require.ErrorContains(t, err, tc.failed)
				texts = append(texts, err.Error())
			}
			said := false
			for _, check := range results[0].Verifications {
				texts = append(texts, check.Error)
				said = said || strings.Contains(check.Error, tc.failed)
			}
			require.True(t, said, "a check says %q", tc.failed)
			for _, text := range texts {
				require.Less(t, len(text), tc.limit, "%.200s", text)
			}
			requireShortLines(t, logged.String(), 2*tc.limit)
		})
	}
}

// An answer that is not JSON fails the check of an interface whose every answer is JSON, and the
// error and the lines logged quote a bounded part of it.
func TestACheckQuotesABoundedPartOfAnAnswerThatIsNotJSON(t *testing.T) {
	answer := strings.Repeat("a", 1<<20) + "("
	for _, request := range checkRequests() {
		if request.path == "/" {
			request.path = "/blocks/by_height/1" // the REST proxy reads any answer to the root path
		}
		t.Run(request.name, func(t *testing.T) {
			var logged bytes.Buffer
			t.Cleanup(utils.SetStdLogger(zerolog.New(&logged)))
			_, err := request.send(t, checkReplyNode(t, http.StatusOK, answer, false))
			require.Error(t, err)
			require.Less(t, len(err.Error()), 8<<10, "%.200s", err)
			requireShortLines(t, logged.String(), 8<<10)
		})
	}
}

func requireShortLines(t *testing.T, logged string, limit int) {
	t.Helper()
	for line := range strings.Lines(logged) {
		require.Less(t, len(line), limit, "%.200s", line)
	}
}
