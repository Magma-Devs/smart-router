package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A read's fault the node wrote as its own error document counts toward --bench-after only once
// another provider answers the same request, on JSON-RPC, Tendermint RPC and REST as on GraphQL
// (readFaultHolder). These tests send reads through the real listener, router and sender to local
// upstreams, and read the endpoints' counters.

// nodeErrorDocumentRead is one read through a listener, the node's error document for it, and what
// a provider that serves the read answers.
type nodeErrorDocumentRead struct {
	name   string
	iface  failedReplyInterface
	fault  refusalReply
	answer refusalReply
}

const (
	jsonRPCInternalError  = `{"jsonrpc":"2.0","id":77,"error":{"code":-32603,"message":"internal error"}}`
	restInternalError     = `{"code":2,"message":"internal error","details":[]}`
	tendermintBlockAnswer = `{"jsonrpc":"2.0","id":-1,"result":{"block":{"header":{"height":"5"}}}}`
)

// nodeErrorDocumentReads are the reads whose fault is held: each interface's error document, under
// a 2xx and under a 5xx. Batches have their own test (TestReadBatch_ANodeErrorDocumentIsHeld).
func nodeErrorDocumentReads() []nodeErrorDocumentRead {
	interfaces := map[string]failedReplyInterface{}
	for _, iface := range failedReplyInterfaces() {
		interfaces[iface.apiInterface] = iface
	}
	jsonRPC := interfaces[spectypes.APIInterfaceJsonRPC]
	tendermintPOST := interfaces[spectypes.APIInterfaceTendermintRPC]
	tendermintGET := tendermintPOST
	tendermintGET.method, tendermintGET.path, tendermintGET.body = http.MethodGet, "/block?height=5", ""
	rest := interfaces[spectypes.APIInterfaceRest]

	jsonRPCAnswer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":77,"result":"0x10"}`}
	return []nodeErrorDocumentRead{
		{"JSON-RPC: an error object inside a 200", jsonRPC, refusalReply{http.StatusOK, jsonRPCInternalError}, jsonRPCAnswer},
		{"JSON-RPC: an error object under a 500", jsonRPC, refusalReply{http.StatusInternalServerError, jsonRPCInternalError}, jsonRPCAnswer},
		{"Tendermint RPC: an error object inside a 200", tendermintPOST, refusalReply{http.StatusOK, cometBFTInternalError("")}, refusalReply{http.StatusOK, tendermintBlockAnswer}},
		{"Tendermint RPC: an error object under a 500", tendermintPOST, refusalReply{http.StatusInternalServerError, cometBFTInternalError("")}, refusalReply{http.StatusOK, tendermintBlockAnswer}},
		{"Tendermint RPC: a GET's error object under a 500", tendermintGET, refusalReply{http.StatusInternalServerError, cometBFTInternalError("")}, refusalReply{http.StatusOK, tendermintBlockAnswer}},
		{"REST: a JSON body under a 500", rest, refusalReply{http.StatusInternalServerError, restInternalError}, refusalReply{http.StatusOK, `{"block":{"header":{"height":"17"}}}`}},
		{"REST: a JSON body under a 503", rest, refusalReply{http.StatusServiceUnavailable, restInternalError}, refusalReply{http.StatusOK, `{"block":{"header":{"height":"17"}}}`}},
	}
}

// countingReplyUpstream answers every request with reply and counts the requests in hits. Its JSON-RPC
// replies carry the ids the router sent (newIDEchoingServer), as a node's do.
func countingReplyUpstream(t *testing.T, reply refusalReply, hits *atomic.Int64) string {
	t.Helper()
	upstream := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(reply.body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// TestRead_ANodeErrorDocumentEveryProviderGivesBenchesNone: when every provider answers a read with
// the node's own error document, no provider answered it, so none is counted toward --bench-after,
// however many such reads arrive.
func TestRead_ANodeErrorDocumentEveryProviderGivesBenchesNone(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	for _, read := range nodeErrorDocumentReads() {
		t.Run(read.name, func(t *testing.T) {
			benchAfter(t, threshold)
			var hits atomic.Int64
			send, endpoints := startFailedReplyRouterWithEndpoints(t, read.iface,
				countingReplyUpstream(t, read.fault, &hits), countingReplyUpstream(t, read.fault, &hits))
			for range 2 * threshold {
				send()
			}
			require.GreaterOrEqual(t, hits.Load(), int64(2*threshold), "every read reached a provider")
			for i, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
			}
		})
	}
}

// TestRead_ANodeErrorDocumentAnotherProviderAnswersStillCounts: the same error document from one
// provider while another answers the same read is counted against the first, once for each read it
// was asked, and benches it at --bench-after. The provider that answered is not counted.
func TestRead_ANodeErrorDocumentAnotherProviderAnswersStillCounts(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	for _, read := range nodeErrorDocumentReads() {
		t.Run(read.name, func(t *testing.T) {
			benchAfter(t, threshold)
			var faultyHits, answeringHits atomic.Int64
			// The faulty provider is the only primary and the answering one the backup, so every
			// read is asked of the faulty one first while it is in rotation.
			send, endpoints := startFailedReplyRouterWithTiers(t, read.iface,
				[]string{countingReplyUpstream(t, read.fault, &faultyHits)}, []string{countingReplyUpstream(t, read.answer, &answeringHits)})
			faulty, answering := endpoints[0], endpoints[1]
			for asked := uint64(1); asked <= threshold; asked++ {
				clientRead := send()
				require.Equal(t, http.StatusOK, clientRead.status, "the caller gets the answer: %s", clientRead.body)
				require.Equal(t, int64(asked), faultyHits.Load(), "the faulty provider is asked first")
				require.Equal(t, asked, faulty.ConnectionRefusals, "one count for each read the faulty provider failed")
				require.Equal(t, asked < threshold, faulty.IsEnabled(), "benched at --bench-after, and not before")
			}
			require.True(t, answering.IsEnabled())
			require.Zero(t, answering.ConnectionRefusals, "the provider that answered is not counted")
			require.Positive(t, answeringHits.Load())
		})
	}
}

// TestRead_AFaultOutsideANodeErrorDocumentStillCounts: a fault that is not the node's own error
// document (a page, a text body, a JSON-RPC error under a gateway's status) is counted at once, as
// before, whether or not another provider answers.
func TestRead_AFaultOutsideANodeErrorDocumentStillCounts(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	interfaces := map[string]failedReplyInterface{}
	for _, iface := range failedReplyInterfaces() {
		interfaces[iface.apiInterface] = iface
	}
	tendermintGET := interfaces[spectypes.APIInterfaceTendermintRPC]
	tendermintGET.method, tendermintGET.path, tendermintGET.body = http.MethodGet, "/block?height=5", ""
	for _, tc := range []struct {
		name  string
		iface failedReplyInterface
		fault refusalReply
	}{
		{"JSON-RPC: a page inside a 200", interfaces[spectypes.APIInterfaceJsonRPC], refusalReply{http.StatusOK, graphQLTestPage}},
		{"JSON-RPC: a text body under a 500", interfaces[spectypes.APIInterfaceJsonRPC], refusalReply{http.StatusInternalServerError, "internal error"}},
		{"JSON-RPC: an error object under a 502", interfaces[spectypes.APIInterfaceJsonRPC], refusalReply{http.StatusBadGateway, jsonRPCInternalError}},
		{"Tendermint RPC: a GET's page under a 500", tendermintGET, refusalReply{http.StatusInternalServerError, graphQLTestPage}},
		{"REST: a page under a 500", interfaces[spectypes.APIInterfaceRest], refusalReply{http.StatusInternalServerError, graphQLTestPage}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, threshold)
			var hits atomic.Int64
			send, endpoints := startFailedReplyRouterWithEndpoints(t, tc.iface,
				countingReplyUpstream(t, tc.fault, &hits), countingReplyUpstream(t, tc.fault, &hits))
			for range 2 * threshold {
				send()
			}
			for i, endpoint := range endpoints {
				require.False(t, endpoint.IsEnabled(), "endpoint %d is counted at once and benched at --bench-after", i)
			}
		})
	}
}

// TestRelayInnerDirect_NodeErrorDocumentIsHeldPerRequest drives relayInnerDirect with a request's
// holder in its context, over JSON-RPC. A client read's error document, inside a 2xx or under a
// 500, is held, and counts when a different provider answers the same request, not when another url
// of the same provider does, and not after its endpoint's health is reset; a fault that arrives
// once a different provider answered counts at once; the router's own health check and a write
// count at once, holder or not.
func TestRelayInnerDirect_NodeErrorDocumentIsHeldPerRequest(t *testing.T) {
	read := &spectypes.Api{Name: "eth_blockNumber"}
	write := &spectypes.Api{Name: "eth_sendRawTransaction", Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}
	relay := func(t *testing.T, ctx context.Context, h *directRelayHarness, api *spectypes.Api, routerHealthCheck bool) {
		t.Helper()
		msg := &mockChainMessage{requestData: []byte(`{"jsonrpc":"2.0","id":77,"method":"` + api.Name + `","params":[]}`), api: api}
		msg.checkResponseError = func(data []byte, _ int) (bool, string) {
			if string(data) == jsonRPCInternalError {
				return true, "internal error"
			}
			return false, ""
		}
		_, _ = h.rpcss.relayInnerDirect(ctx, h.session, &common.RelayResult{}, 5*time.Second, 30*time.Second,
			msg, msg.requestData, func() bool { return false }, nil, routerHealthCheck)
	}
	answer := `{"jsonrpc":"2.0","id":77,"result":"0x10"}`

	for _, fault := range []refusalReply{{http.StatusOK, jsonRPCInternalError}, {http.StatusInternalServerError, jsonRPCInternalError}} {
		t.Run(fmt.Sprintf("a client read's error document under a %d waits for the request's answer", fault.status), func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			faulty := newDirectRelayHarness(t, fault.status, fault.body)
			relay(t, ctx, faulty, read, false)
			require.True(t, faulty.endpoint.IsEnabled(), "held: no answer yet")
			require.Zero(t, faulty.endpoint.ConnectionRefusals)

			answering := newDirectRelayHarness(t, http.StatusOK, answer).ofProvider("another-provider")
			relay(t, ctx, answering, read, false)
			require.False(t, faulty.endpoint.IsEnabled(), "a different provider's answer counts the held fault")
			require.True(t, answering.endpoint.IsEnabled())
		})

		t.Run(fmt.Sprintf("a client read's error document under a %d is not settled by another url of the same provider", fault.status), func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			faulty := newDirectRelayHarness(t, fault.status, fault.body)
			relay(t, ctx, faulty, read, false)
			relay(t, ctx, newDirectRelayHarness(t, http.StatusOK, answer), read, false)
			require.True(t, faulty.endpoint.IsEnabled(), "still held: only the same provider answered")
			require.Zero(t, faulty.endpoint.ConnectionRefusals)

			relay(t, ctx, newDirectRelayHarness(t, http.StatusOK, answer).ofProvider("another-provider"), read, false)
			require.False(t, faulty.endpoint.IsEnabled(), "a different provider's answer counts it")
		})

		t.Run(fmt.Sprintf("a client read's error document under a %d held before its endpoint's health is reset does not count after it", fault.status), func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			faulty := newDirectRelayHarness(t, fault.status, fault.body)
			relay(t, ctx, faulty, read, false)
			faulty.endpoint.ResetHealth()
			relay(t, ctx, newDirectRelayHarness(t, http.StatusOK, answer).ofProvider("another-provider"), read, false)
			require.True(t, faulty.endpoint.IsEnabled(), "the reset cleared the fault held before it")
			require.Zero(t, faulty.endpoint.ConnectionRefusals)
		})

		t.Run(fmt.Sprintf("an error document under a %d after a different provider answered counts at once", fault.status), func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			readFaultHolderOf(ctx).answer("another-provider")
			faulty := newDirectRelayHarness(t, fault.status, fault.body)
			relay(t, ctx, faulty, read, false)
			require.False(t, faulty.endpoint.IsEnabled())
		})

		t.Run(fmt.Sprintf("the router's health check counts an error document under a %d at once", fault.status), func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			faulty := newDirectRelayHarness(t, fault.status, fault.body)
			relay(t, ctx, faulty, read, true)
			require.False(t, faulty.endpoint.IsEnabled())
		})

		t.Run(fmt.Sprintf("a write's error document under a %d counts at once", fault.status), func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			faulty := newDirectRelayHarness(t, fault.status, fault.body)
			relay(t, ctx, faulty, write, false)
			require.False(t, faulty.endpoint.IsEnabled())
		})
	}
}

// TestReadFaultInErrorsDocument reads which replies, already filed as the endpoint's fault, are a
// read's fault held on the node's own error document.
func TestReadFaultInErrorsDocument(t *testing.T) {
	read := &mockChainMessage{api: &spectypes.Api{Name: "a_read"}}
	write := &mockChainMessage{api: &spectypes.Api{Name: "a_write", Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}}
	reply := func(status int, body string) *common.RelayResult {
		return &common.RelayResult{StatusCode: status, Reply: &pairingtypes.RelayReply{Data: []byte(body)}}
	}
	for _, tc := range []struct {
		name         string
		apiInterface string
		message      *mockChainMessage
		result       *common.RelayResult
		held         bool
	}{
		{"JSON-RPC error object", spectypes.APIInterfaceJsonRPC, read, reply(200, jsonRPCInternalError), true},
		{"JSON-RPC batch with an error object", spectypes.APIInterfaceJsonRPC, read, reply(200, `[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"x"}}]`), true},
		{"Tendermint RPC error object under a 500", spectypes.APIInterfaceTendermintRPC, read, reply(500, cometBFTInternalError("")), true},
		{"REST JSON body", spectypes.APIInterfaceRest, read, reply(500, restInternalError), true},
		{"JSON-RPC error object of a write", spectypes.APIInterfaceJsonRPC, write, reply(200, jsonRPCInternalError), false},
		{"REST JSON body of a write", spectypes.APIInterfaceRest, write, reply(500, restInternalError), false},
		{"JSON-RPC page", spectypes.APIInterfaceJsonRPC, read, reply(200, graphQLTestPage), false},
		{"JSON-RPC string error", spectypes.APIInterfaceJsonRPC, read, reply(200, `{"error":"invalid api key"}`), false},
		{"JSON-RPC results only", spectypes.APIInterfaceJsonRPC, read, reply(200, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`), false},
		{"JSON-RPC error object followed by a page", spectypes.APIInterfaceJsonRPC, read, reply(200, jsonRPCInternalError+graphQLTestPage), false},
		{"REST page", spectypes.APIInterfaceRest, read, reply(500, graphQLTestPage), false},
		{"REST text", spectypes.APIInterfaceRest, read, reply(500, "internal error"), false},
		{"REST JSON array", spectypes.APIInterfaceRest, read, reply(500, `["internal error"]`), false},
		{"REST cut-off JSON", spectypes.APIInterfaceRest, read, reply(500, `{"code":2,"message":`), false},
		{"gRPC", spectypes.APIInterfaceGrpc, read, reply(13, `{"code":13}`), false},
		{"no reply", spectypes.APIInterfaceJsonRPC, read, &common.RelayResult{StatusCode: 200}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.held, readFaultInErrorsDocument(tc.apiInterface, tc.message, tc.result))
		})
	}
	require.False(t, readFaultInErrorsDocument(spectypes.APIInterfaceJsonRPC, nil, reply(200, jsonRPCInternalError)), "no message")
	require.False(t, readFaultInErrorsDocument(spectypes.APIInterfaceJsonRPC, read, nil), "no result")
}

// TestReadFaultInServerErrorDocument reads which failures of a JSON-RPC sender, already filed as the
// endpoint's fault, are a 5xx carrying the node's own JSON-RPC error.
func TestReadFaultInServerErrorDocument(t *testing.T) {
	read := &mockChainMessage{api: &spectypes.Api{Name: "a_read"}}
	write := &mockChainMessage{api: &spectypes.Api{Name: "a_write", Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}}
	statusError := func(status int, body string) error {
		return fmt.Errorf("relay failed: %w", &routersession.HTTPStatusError{StatusCode: status, Body: []byte(body)})
	}
	for _, tc := range []struct {
		name         string
		apiInterface string
		message      *mockChainMessage
		err          error
		held         bool
	}{
		{"an error object under a 500", spectypes.APIInterfaceJsonRPC, read, statusError(500, jsonRPCInternalError), true},
		{"an error object under a 503", spectypes.APIInterfaceJsonRPC, read, statusError(503, jsonRPCInternalError), true},
		{"Tendermint RPC: an error object under a 500", spectypes.APIInterfaceTendermintRPC, read, statusError(500, cometBFTInternalError("")), true},
		{"a write's error object under a 500", spectypes.APIInterfaceJsonRPC, write, statusError(500, jsonRPCInternalError), false},
		{"an error object under a 502", spectypes.APIInterfaceJsonRPC, read, statusError(502, jsonRPCInternalError), false},
		{"an error object under a 504", spectypes.APIInterfaceJsonRPC, read, statusError(504, jsonRPCInternalError), false},
		{"a text body under a 500", spectypes.APIInterfaceJsonRPC, read, statusError(500, "internal error"), false},
		{"a JSON body that is not JSON-RPC under a 500", spectypes.APIInterfaceJsonRPC, read, statusError(500, restInternalError), false},
		{"REST is read by its reply", spectypes.APIInterfaceRest, read, statusError(500, jsonRPCInternalError), false},
		{"not a status error", spectypes.APIInterfaceJsonRPC, read, errors.New("connection refused"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.held, readFaultInServerErrorDocument(tc.apiInterface, tc.message, tc.err))
		})
	}
}

// TestRead_AnotherProvidersCallerErrorIsNotAnAnswer: a held fault waits for another provider's
// answer, and a caller's error from another provider (a request every node refuses the same way) is
// not one. The faulting provider is not counted.
func TestRead_AnotherProvidersCallerErrorIsNotAnAnswer(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	interfaces := map[string]failedReplyInterface{}
	for _, iface := range failedReplyInterfaces() {
		interfaces[iface.apiInterface] = iface
	}
	for _, tc := range []struct {
		name        string
		iface       failedReplyInterface
		fault       refusalReply
		callerError refusalReply
	}{
		{
			"JSON-RPC", interfaces[spectypes.APIInterfaceJsonRPC],
			refusalReply{http.StatusOK, jsonRPCInternalError},
			refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"invalid argument 0: hex string has length 2, want 40 for common.Address"}}`},
		},
		{
			"Tendermint RPC", interfaces[spectypes.APIInterfaceTendermintRPC],
			refusalReply{http.StatusOK, cometBFTInternalError("")},
			refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"Invalid params","data":"error converting http params to arguments: invalid character 'a' looking for beginning of value"}}`},
		},
		{
			"REST", interfaces[spectypes.APIInterfaceRest],
			refusalReply{http.StatusInternalServerError, restInternalError},
			refusalReply{http.StatusBadRequest, `{"code":3,"message":"invalid height","details":[]}`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, threshold)
			var faultyHits, callerErrorHits atomic.Int64
			send, endpoints := startFailedReplyRouterWithTiers(t, tc.iface,
				[]string{countingReplyUpstream(t, tc.fault, &faultyHits)}, []string{countingReplyUpstream(t, tc.callerError, &callerErrorHits)})
			for range 2 * threshold {
				send()
			}
			require.Equal(t, int64(2*threshold), faultyHits.Load(), "every read is asked of the faulting provider first")
			require.Equal(t, int64(2*threshold), callerErrorHits.Load(), "then of the other one, which answers with the caller's error")
			for i, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
			}
		})
	}
}

// TestReadBatch_ANodeErrorDocumentIsHeld: a JSON-RPC batch read whose reply is the node's error
// document, here a 500 carrying an error object for each element, is held as a single read's is.
// With batch retries off (the default), a batch is asked of one provider only, so no other provider
// answers it and it is not counted. With batch retries on, another provider's answer counts it.
func TestReadBatch_ANodeErrorDocumentIsHeld(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	var batch failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceJsonRPC {
			batch = iface
		}
	}
	batch.body = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`
	fault := refusalReply{http.StatusInternalServerError, `[{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}]`}
	answer := refusalReply{http.StatusOK, `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`}

	t.Run("batch retries off: not counted", func(t *testing.T) {
		benchAfter(t, threshold)
		var hits atomic.Int64
		send, endpoints := startFailedReplyRouterWithTiers(t, batch,
			[]string{countingReplyUpstream(t, fault, &hits), countingReplyUpstream(t, fault, &hits)}, nil)
		for range 2 * threshold {
			send()
		}
		require.Equal(t, int64(2*threshold), hits.Load(), "each batch is asked of one provider")
		for i, endpoint := range endpoints {
			require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
			require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
		}
	})

	t.Run("batch retries on: another provider's answer counts it", func(t *testing.T) {
		benchAfter(t, threshold)
		original := relaycore.DisableBatchRequestRetry
		relaycore.DisableBatchRequestRetry = false
		t.Cleanup(func() { relaycore.DisableBatchRequestRetry = original })
		var faultyHits, answeringHits atomic.Int64
		send, endpoints := startFailedReplyRouterWithTiers(t, batch,
			[]string{countingReplyUpstream(t, fault, &faultyHits)}, []string{countingReplyUpstream(t, answer, &answeringHits)})
		for asked := uint64(1); asked <= threshold; asked++ {
			clientRead := send()
			require.Equal(t, http.StatusOK, clientRead.status, "the caller gets the answer: %s", clientRead.body)
			require.Equal(t, asked, endpoints[0].ConnectionRefusals)
		}
		require.False(t, endpoints[0].IsEnabled())
		require.Zero(t, endpoints[1].ConnectionRefusals)
	})
}
