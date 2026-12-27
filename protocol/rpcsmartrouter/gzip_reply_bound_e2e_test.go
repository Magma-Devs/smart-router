package rpcsmartrouter

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// gzipReplyBoundForTest is the bound the tests here inflate a reply under a status below 400 within,
// in place of the router's 128 MiB (routersession.SwapInflatedReplyBoundForTest).
const gzipReplyBoundForTest = 64 << 10

// gzipBoundAnswer is an interface's answer to its request in failedReplyInterfaces, and the same
// answer grown to size bytes by a padding field that changes nothing the router reads.
type gzipBoundAnswer struct {
	plain  string
	padded func(size int) string
}

func gzipBoundAnswers() map[string]gzipBoundAnswer {
	pad := func(prefix, suffix string) func(size int) string {
		return func(size int) string {
			fill := size - len(prefix) - len(suffix)
			if fill < 0 {
				fill = 0
			}
			return prefix + strings.Repeat("a", fill) + suffix
		}
	}
	return map[string]gzipBoundAnswer{
		"jsonrpc": {
			plain:  `{"jsonrpc":"2.0","id":77,"result":"0x10"}`,
			padded: pad(`{"jsonrpc":"2.0","id":77,"result":"0x10","pad":"`, `"}`+gzipBodyIDRoom),
		},
		"rest": {
			plain:  `{"block_id":{"hash":"abc"},"block":{"header":{"height":"17"}}}`,
			padded: pad(`{"block_id":{"hash":"abc"},"block":{"header":{"height":"17"}},"pad":"`, `"}`),
		},
		"tendermintrpc": {
			plain:  `{"jsonrpc":"2.0","id":77,"result":{"sync_info":{"latest_block_height":"16"}}}`,
			padded: pad(`{"jsonrpc":"2.0","id":77,"result":{"sync_info":{"latest_block_height":"16"},"pad":"`, `"}}`+gzipBodyIDRoom),
		},
		"graphql": {
			plain:  `{"data":{"chainIdentifier":"35834a8a"}}`,
			padded: pad(`{"data":{"chainIdentifier":"35834a8a"},"extensions":{"pad":"`, `"}}`),
		},
	}
}

// gzipBodyIDRoom ends a JSON-RPC body whose size a test sets. A node answers under the id the router
// sent, which can be longer than the one the body is written with, and the spaces give way to it, so
// the body a node sends has the size the test asked for (underSentID).
var gzipBodyIDRoom = strings.Repeat(" ", 20)

// underSentID is body as a node answers request with it: under the id the request carries, at the size
// body has. A body that holds no gzipBodyIDRoom grows with a longer id.
func underSentID(request []byte, body string) []byte {
	sent := bytes.TrimRight(echoRequestIDs(request, []byte(body)), " ")
	return append(sent, bytes.Repeat([]byte(" "), max(0, len(body)-len(sent)))...)
}

// gzipUpstream answers every request 200 with body, under the id the request carries, in a lone gzip
// when gzipped, and counts the requests in arrivals.
func gzipUpstream(t *testing.T, body string, gzipped bool, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, _ := io.ReadAll(r.Body)
		sent := underSentID(request, body)
		if gzipped {
			sent = fasthttp.AppendGzipBytes(nil, sent)
		}
		arrivals.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if gzipped {
			w.Header().Set("Content-Encoding", "gzip")
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(sent)
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// TestAGzipReplyBelow400_IsInflatedWithinTheBound sends each HTTP interface's request
// through a real listener, the router and the direct sender. A node's 200 in a lone gzip that
// inflates within the bound is served decoded, without a Content-Encoding, and no other provider is
// asked. One that inflates past it is not read: the relay asks the backup, and the client gets the
// backup's answer. When the only provider's reply inflates past the bound, no part of it is served:
// the client gets the router's own error, a 502 on JSON-RPC, REST and Tendermint RPC.
func TestAGzipReplyBelow400_IsInflatedWithinTheBound(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	t.Cleanup(routersession.SwapInflatedReplyBoundForTest(gzipReplyBoundForTest))
	answers := gzipBoundAnswers()

	for _, iface := range failedReplyInterfaces() {
		answer, ok := answers[iface.name]
		require.True(t, ok, iface.name)
		// The client asks for identity, so the listener sends the reply in no coding and the client's
		// transport decodes nothing: the headers read here are the router's.
		iface.headers = map[string]string{"Accept-Encoding": "identity"}

		t.Run(fmt.Sprintf("%s, at the bound, is served decoded", iface.name), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			atTheBound := answer.padded(gzipReplyBoundForTest)
			require.Len(t, atTheBound, gzipReplyBoundForTest)
			var primaryAsked, backupAsked atomic.Int32
			primary := gzipUpstream(t, atTheBound, true, &primaryAsked)
			backup := gzipUpstream(t, answer.plain, false, &backupAsked)
			send, _ := startFailedReplyRouterWithTiers(t, iface, []string{primary}, []string{backup})

			read := send()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, atTheBound, read.body, "the primary's answer, decoded")
			require.Empty(t, read.header.Values("Content-Encoding"), "the body goes back in no coding")
			require.EqualValues(t, 1, primaryAsked.Load())
			require.Zero(t, backupAsked.Load(), "the backup is not asked")
		})

		t.Run(fmt.Sprintf("%s, one byte past the bound, is not read and the backup answers", iface.name), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			relayEnds := captureRelayEnds(t)
			pastTheBound := answer.padded(gzipReplyBoundForTest + 1)
			require.Len(t, pastTheBound, gzipReplyBoundForTest+1)
			var primaryAsked, backupAsked atomic.Int32
			primary := gzipUpstream(t, pastTheBound, true, &primaryAsked)
			backup := gzipUpstream(t, answer.plain, false, &backupAsked)
			send, _ := startFailedReplyRouterWithTiers(t, iface, []string{primary}, []string{backup})

			read := send()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, answer.plain, read.body, "the client gets the backup's answer")
			require.Empty(t, read.header.Values("Content-Encoding"))
			require.EqualValues(t, 1, primaryAsked.Load(), "the primary is asked first")
			require.EqualValues(t, 1, backupAsked.Load(), "the backup is asked")
			require.Eventually(t, func() bool { return len(relayEnds()) > 0 }, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, attemptOutcomeTransportError, relayEndAttemptOutcome(t, relayEnds(), "upstream-1"),
				"relay_end files the primary's attempt as one no reply came back from")
			guid, err := strconv.ParseUint(read.guid, 10, 64)
			require.NoError(t, err)
			_, attempts := relayEndAttemptCodes(t, relayEnds, guid)
			require.Equal(t, relayEndAttemptCode{ErrorCode: "UNKNOWN_ERROR", Retryable: true}, attempts[0])
		})

		t.Run(fmt.Sprintf("%s, past the bound on the only provider, gets the router's own error", iface.name), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			var asked atomic.Int32
			only := gzipUpstream(t, answer.padded(4*gzipReplyBoundForTest), true, &asked)
			send := startFailedReplyRouter(t, iface, only)

			read := send()
			require.NotContains(t, read.body, strings.Repeat("a", 64), "no part of the reply is served")
			require.Empty(t, read.header.Values("Content-Encoding"))
			require.Positive(t, asked.Load())
			if iface.graphQLShape {
				// The GraphQL listener answers a reply the router cannot read with its 500, as it
				// answers a gzip stream that does not inflate (a checksum mismatch) on main.
				require.Equal(t, http.StatusInternalServerError, read.status, read.body)
				return
			}
			require.Equal(t, http.StatusBadGateway, read.status, read.body)
			require.NotEmpty(t, routerErrorMessage(t, iface, read.body), read.body)
		})
	}
}

// A write that every node accepted, in a gzip that inflates past the bound, has no answer the router
// can read, so a copy may have run: the client gets the router's unknown outcome, with
// Router-Write-Outcome: unknown, on every HTTP interface, never the 502 a read gets, and no part of
// the reply. The same acceptance at the bound is read, and is no unknown outcome.
func TestAWriteReplyPastTheGzipBound_IsAnUnknownOutcome(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	t.Cleanup(routersession.SwapInflatedReplyBoundForTest(gzipReplyBoundForTest))
	graphQLWrite := failedReplyInterface{
		name: "graphql", chainID: "SUI", apiInterface: spectypes.APIInterfaceGraphQL, parser: suiGraphQLWriteParser,
		method: http.MethodPost, path: "/", graphQLShape: true,
		body: `{"query":"mutation { executeTransaction(transactionDataBcs: \"x\", signatures: [\"y\"]) { digest } }"}`,
	}
	for _, write := range []struct {
		iface          failedReplyInterface
		prefix, suffix string // the node's acceptance, around its padding
		unknownStatus  int
	}{
		{evmWrite, `{"jsonrpc":"2.0","id":77,"result":"0xabc","pad":"`, `"}` + gzipBodyIDRoom, http.StatusOK},
		{tendermintPostWrite, `{"jsonrpc":"2.0","id":77,"result":{"code":0,"data":"","log":"","hash":"ABC","pad":"`, `"}}` + gzipBodyIDRoom, http.StatusOK},
		{restWrite, `{"tx_response":{"code":0,"txhash":"ABC","pad":"`, `"}}`, http.StatusInternalServerError},
		{graphQLWrite, `{"data":{"executeTransaction":{"digest":"D1"}},"extensions":{"pad":"`, `"}}`, http.StatusOK},
	} {
		write.iface.headers = map[string]string{"Accept-Encoding": "identity"}
		send := func(t *testing.T, size int) failedReplyClientRead {
			withFreshRelayHoldoff(t)
			acceptance := write.prefix + strings.Repeat("a", size-len(write.prefix)-len(write.suffix)) + write.suffix
			var a, b atomic.Int32
			read := startFailedReplyRouter(t, write.iface,
				gzipUpstream(t, acceptance, true, &a), gzipUpstream(t, acceptance, true, &b))()
			require.NotZero(t, a.Load()+b.Load())
			require.Empty(t, read.header.Values("Content-Encoding"))
			return read
		}

		t.Run(write.iface.name+", at the bound, is read", func(t *testing.T) {
			read := send(t, gzipReplyBoundForTest)
			require.Equal(t, http.StatusOK, read.status)
			require.NotEqual(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Contains(t, read.body, strings.Repeat("a", 64), "the node's acceptance is served")
		})

		t.Run(write.iface.name+", one byte past the bound, is an unknown outcome", func(t *testing.T) {
			read := send(t, gzipReplyBoundForTest+1)
			require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, write.unknownStatus, read.status)
			require.NotContains(t, read.body, strings.Repeat("a", 64), "no part of the reply is served")
		})
	}
}
