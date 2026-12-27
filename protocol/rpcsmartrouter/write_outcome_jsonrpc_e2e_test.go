package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5232 end to end: a write goes through a real JSON-RPC or Tendermint RPC listener, the real
// router and the real direct sender to httptest upstreams, and the test asserts what the client
// reads: the HTTP status, the body, Router-Write-Outcome, Router-Tx-Hash and Router-Guid.

// evmRawTx is the signed transaction eth_sendRawTransaction sends here. Its hash is keccak-256 of
// its bytes, whatever they hold.
const evmRawTx = "0x02f86c0180843b9aca00825208940000000000000000000000000000000000000000880de0b6b3a764000080c0"

func evmRawTxKeccak(t *testing.T) string {
	t.Helper()
	raw, err := hexutil.Decode(evmRawTx)
	require.NoError(t, err)
	return hexutil.Encode(crypto.Keccak256(raw))
}

// writeIface is a write on chainID's apiInterface, whose window is short enough for a test that
// waits out a copy that never answers.
func writeIface(name, chainID, apiInterface, method, path, body string) failedReplyInterface {
	return failedReplyInterface{
		name: name, chainID: chainID, apiInterface: apiInterface, method: method, path: path, body: body, jsonRpcShape: true,
		parser: func(t *testing.T) chainlib.ChainParser {
			t.Helper()
			parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), chainID, apiInterface,
				http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), nil, "../../", nil)
			require.NoError(t, err)
			if closeServer != nil {
				t.Cleanup(closeServer)
			}
			shortenWriteWindow(t, parser, chainID)
			return parser
		},
	}
}

var (
	evmWrite = writeIface("jsonrpc", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
		`{"jsonrpc":"2.0","id":77,"method":"eth_sendRawTransaction","params":["`+evmRawTx+`"]}`)
	tendermintPostWrite = writeIface("tendermintrpc POST", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.MethodPost, "/",
		`{"jsonrpc":"2.0","id":77,"method":"broadcast_tx_sync","params":{"tx":"dHg="}}`)
	tendermintGetWrite = writeIface("tendermintrpc GET", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.MethodGet, "/broadcast_tx_sync?tx=0x1234", "")
	bitcoinWrite       = writeIface("bitcoin", "BTC", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
		`{"jsonrpc":"1.0","id":77,"method":"sendrawtransaction","params":["0200000001"]}`)
)

// routerWriteReply is the router's own reply to a write, as the client reads it.
type routerWriteReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   struct {
		Code    int               `json:"code"`
		Message string            `json:"message"`
		Data    map[string]string `json:"data"`
	} `json:"error"`
}

// requireRefusedWriteBatch asserts Part I R-C's refusal of a batch that holds a write (Avi's ruling of
// 12-09 on ticket 5953): HTTP 400, one JSON-RPC error object, not an array, under id null, with
// REQUEST_REFUSED, its one sentence, and write_outcome not_sent and the guid Router-Guid carries in
// error.data; Router-Write-Outcome is outcomes, one value per request of the batch.
func requireRefusedWriteBatch(t *testing.T, read failedReplyClientRead, outcomes string) {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, read.status, read.body)
	require.Equal(t, outcomes, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	var reply routerWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &reply), "one object, not an array: %s", read.body)
	require.Equal(t, "2.0", reply.JSONRPC)
	require.Equal(t, "null", string(reply.ID))
	require.Equal(t, chainlib.RouterReplyRequestRefused.Code, reply.Error.Code)
	require.Equal(t, refusedWriteBatchSentence, reply.Error.Message)
	require.Equal(t, map[string]string{
		"router_error":  chainlib.RouterReplyRequestRefused.Name,
		"write_outcome": writeOutcomeNotSent,
		"guid":          read.guid,
	}, reply.Error.Data)
}

// requireRouterWriteReply asserts the router's own reply to a write (MAG-5232 Expected 4 to 6): HTTP
// 200, a JSON-RPC error object with code's code, the id, router_error, write_outcome, tx_hash when
// there is one, the guid Router-Guid carries, and the outcome and hash headers. It returns the reply.
func requireRouterWriteReply(t *testing.T, read failedReplyClientRead, code chainlib.RouterReplyCode, outcome, id, txHash string) routerWriteReply {
	t.Helper()
	require.Equal(t, http.StatusOK, read.status, "a router reply to a write is HTTP 200: a 5xx gets the write sent again. body=%s", read.body)
	require.Contains(t, read.contentType, "application/json", "the router's JSON, never labelled with a node's Content-Type")
	var reply routerWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
	require.Equal(t, "2.0", reply.JSONRPC)
	require.JSONEq(t, id, string(reply.ID), "the caller's id")
	require.Equal(t, code.Code, reply.Error.Code, read.body)
	require.Equal(t, code.Name, reply.Error.Data["router_error"])
	require.Equal(t, outcome, reply.Error.Data["write_outcome"])
	require.NotEmpty(t, read.guid)
	require.Equal(t, read.guid, reply.Error.Data["guid"], "the body's guid is Router-Guid")
	require.Equal(t, outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, txHash, read.header.Get(common.TX_HASH_HEADER_NAME))
	require.Equal(t, txHash, reply.Error.Data["tx_hash"])
	require.Empty(t, read.nodeError, "the router's own reply is not a node's error")
	for _, leak := range []string{"127.0.0.1", "upstream-", "503", "Service Unavailable"} {
		require.NotContains(t, reply.Error.Message, leak, "no provider and no transport in the sentence")
	}
	return reply
}

// requireUnknownWrite asserts the OUTCOME_UNKNOWN reply with Part I's sentence, naming txHash.
func requireUnknownWrite(t *testing.T, read failedReplyClientRead, id, txHash string) {
	t.Helper()
	reply := requireRouterWriteReply(t, read, chainlib.RouterReplyOutcomeUnknown, writeOutcomeUnknown, id, txHash)
	require.Equal(t, unknownWriteMessage(txHash), reply.Error.Message)
	require.True(t, strings.HasPrefix(reply.Error.Message, "Status unknown - this transaction may have been broadcast. "))
}

func shortWriteBudget(t *testing.T) {
	t.Helper()
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond // stateful processing budget: 6 x 300 ms
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })
}

// No copy was accepted and at least one may have run: the client gets the router's OUTCOME_UNKNOWN
// reply with the hash, not a node's 5xx (MAG-5232 Expected 1 and 4; tests 1 to 4 and 18). A 5xx
// often comes from a gateway that had already passed the transaction to a node; a client that reads
// it as "failed" signs a new transaction. A refusal beside a copy that may have run is still unknown.
func TestJSONRPCWrite_UnknownOutcomeIsTheRoutersReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	for _, c := range []struct {
		name      string
		upstreams func(t *testing.T) []string
	}{
		{"every copy answered 503", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 503, `{"message":"no healthy upstream"}`, "application/json"), answeringUpstream(t, 503, `{"message":"no healthy upstream"}`, "application/json")}
		}},
		{"every copy answered 500", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 500, "internal error", "text/plain"), answeringUpstream(t, 500, "internal error", "text/plain")}
		}},
		{"every copy answered 501", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 501, "not implemented", "text/plain"), answeringUpstream(t, 501, "not implemented", "text/plain")}
		}},
		{"every copy answered 520", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 520, "", ""), answeringUpstream(t, 520, "", "")}
		}},
		{"one copy 503, one refused by 403", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 503, `{"message":"no healthy upstream"}`, "application/json"), answeringUpstream(t, 403, `{"message":"forbidden"}`, "application/json")}
		}},
		{"every copy slower than the write budget", func(t *testing.T) []string {
			return []string{hangingUpstream(t, nil), hangingUpstream(t, nil)}
		}},
		{"every copy answered 200 with an empty body", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 200, "", ""), answeringUpstream(t, 200, "", "")}
		}},
		{"every copy answered 200 with JSON that is not JSON-RPC", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 200, `{}`, "application/json"), answeringUpstream(t, 200, `{"error":"rate limited"}`, "application/json")}
		}},
		{"200 empty, 200 HTML, and a copy that never answered", func(t *testing.T) []string {
			return []string{answeringUpstream(t, 200, "", ""), answeringUpstream(t, 200, "<html>bad gateway</html>", "text/html"), hangingUpstream(t, nil)}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			send := startFailedReplyRouter(t, evmWrite, c.upstreams(t)...)
			requireUnknownWrite(t, send(), `77`, hash)
		})
	}
}

// A gateway's own JSON-RPC error under a 5xx is not the node's answer, so it makes the outcome
// unknown as any 5xx does (MAG-5232 Expected 1; tests 1 to 3). The provider simulator renders every
// error-mode 5xx this way, and the registry puts the endpoint at fault for each body here. Read as the
// node's answer whatever the registry said of it, such a reply went back as the node's 5xx, the reply
// the ticket exists to replace. Nor is EIP-1474's generic -32001 or -32002 under a 5xx, which says
// nothing of the transaction (geth answers a request of its own that timed out with -32002), a write's
// conservatism the session's score does not share. A node's own answer under a 5xx ("insufficient funds",
// bitcoind's -26) goes back as it came only when no copy may have run
// (TestJSONRPCWrite_ANodesJSONRPCReplyIsForwardedAsToday): beside a 503 page the outcome is unknown. So
// is a reply that says the transaction's slot is used ("nonce too low") under a 503 beside one: a copy
// that may have run decides first, and main's handling of that reply holds only when none may have.
func TestJSONRPCWrite_AGatewaysJSONRPCErrorUnderA5xxIsNotTheNodesAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const (
		gatewayError  = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"Internal error"}}`
		gatewayObject = `{"error":{"code":503,"message":"Service Unavailable"}}`
		down          = `{"message":"no healthy upstream"}`
		// EIP-1474's generic codes, which the registry reads by code alone: "resource not found" and
		// "resource unavailable", the code geth answers a request of its own that timed out with.
		notFound    = `{"jsonrpc":"2.0","id":77,"error":{"code":-32001,"message":"Request timeout"}}`
		unavailable = `{"jsonrpc":"2.0","id":77,"error":{"code":-32002,"message":"request timed out"}}`
		// The chain's verdict, which goes back as it came only when no copy may have run.
		insufficientFunds = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
		// A reply the results manager flags as saying the slot is used.
		nonceTooLow = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"nonce too low"}}`
	)
	upstream := func(status int, body string) func(t *testing.T) string {
		return func(t *testing.T) string { return answeringUpstream(t, status, body, "application/json") }
	}
	for _, c := range []struct {
		name      string
		iface     failedReplyInterface
		hashed    bool
		upstreams []func(t *testing.T) string
	}{
		{"jsonrpc: every copy 503 with a JSON-RPC error", evmWrite, true, []func(t *testing.T) string{upstream(503, gatewayError), upstream(503, gatewayError)}},
		{"jsonrpc: every copy 500 with a JSON-RPC error", evmWrite, true, []func(t *testing.T) string{upstream(500, gatewayError), upstream(500, gatewayError)}},
		{"jsonrpc: every copy 503 with an error object", evmWrite, true, []func(t *testing.T) string{upstream(503, gatewayObject), upstream(503, gatewayObject)}},
		{"jsonrpc: a 503 JSON-RPC error and a 503 page", evmWrite, true, []func(t *testing.T) string{upstream(503, gatewayError), upstream(503, down)}},
		{"jsonrpc: a 503 JSON-RPC error and a 403", evmWrite, true, []func(t *testing.T) string{upstream(503, gatewayError), upstream(403, `{"message":"forbidden"}`)}},
		{"tendermintrpc: every copy 503 with a JSON-RPC error", tendermintPostWrite, false, []func(t *testing.T) string{upstream(503, gatewayError), upstream(503, gatewayError)}},
		{"jsonrpc: every copy 503 with -32001", evmWrite, true, []func(t *testing.T) string{upstream(503, notFound), upstream(503, notFound)}},
		{"jsonrpc: a 503 with -32002 beside a 503 page", evmWrite, true, []func(t *testing.T) string{upstream(503, unavailable), upstream(503, down)}},
		{"jsonrpc: a node's insufficient funds under a 503 beside a 503 page", evmWrite, true, []func(t *testing.T) string{upstream(503, insufficientFunds), upstream(503, down)}},
		{"jsonrpc: a nonce too low under a 503 beside a 503 page", evmWrite, true, []func(t *testing.T) string{upstream(503, nonceTooLow), upstream(503, down)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			upstreams := make([]string, len(c.upstreams))
			for i, start := range c.upstreams {
				upstreams[i] = start(t)
			}
			txHash := ""
			if c.hashed {
				txHash = evmRawTxKeccak(t)
			}
			requireUnknownWrite(t, startFailedReplyRouter(t, c.iface, upstreams...)(), `77`, txHash)
		})
	}
}

// Masked mode keeps the unknown reply's sentence and fields (MAG-5061 item 5, MAG-5232 test 5):
// they are the advice the client acts on. Main replaced them with "Internal server error".
func TestJSONRPCWrite_MaskedModeKeepsTheUnknownReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = "true"
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })
	send := startFailedReplyRouter(t, evmWrite,
		answeringUpstream(t, 503, `{"message":"down"}`, "application/json"), answeringUpstream(t, 503, `{"message":"down"}`, "application/json"))
	requireUnknownWrite(t, send(), `77`, evmRawTxKeccak(t))
}

// Every copy refused by status, 401, 402 or 403: the client gets the best-ranked node reply as it
// came, with Router-Write-Outcome: rejected and the hash (MAG-5232 Expected 2, tests 6 and 7). A 429
// is not a refusal: TestJSONRPCWrite_AThrottledCopyMakesTheOutcomeUnknown.
func TestJSONRPCWrite_RejectedByStatusIsTheNodesReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	for _, c := range []struct {
		name       string
		statuses   [2]int
		wantStatus int
		wantBody   string
	}{
		{"every copy answered 401", [2]int{401, 401}, 401, `{"message":"refused"}`},
		{"every copy answered 402", [2]int{402, 402}, 402, `{"message":"refused"}`},
		{"every copy answered 403", [2]int{403, 403}, 403, `{"message":"refused"}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			upstreams := make([]string, 2)
			for i, status := range c.statuses {
				upstreams[i] = answeringUpstream(t, status, `{"message":"refused"}`, "application/json")
			}
			read := startFailedReplyRouter(t, evmWrite, upstreams...)()
			require.Equal(t, c.wantStatus, read.status, read.body)
			require.JSONEq(t, c.wantBody, read.body, "the node's reply as it came")
			require.Equal(t, writeOutcomeRejected, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, evmRawTxKeccak(t), read.header.Get(common.TX_HASH_HEADER_NAME))
			require.NotEmpty(t, read.guid)
		})
	}
}

// A 429 does not prove the node did not run the transaction: a gateway can throttle after it passed
// the write on. So a write every copy answered with 429 is unknown, and so is one with a 429 beside a
// 403, on JSON-RPC and Tendermint RPC: the client gets the router's OUTCOME_UNKNOWN reply, with the
// hash where the chain has a formula, not the node's 429, which reads as "rejected" and gets a new
// transaction signed.
func TestJSONRPCWrite_AThrottledCopyMakesTheOutcomeUnknown(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const throttledBody = `{"code":-32007,"message":"50/second request limit reached"}`
	throttled := func(t *testing.T) string {
		return answeringUpstream(t, http.StatusTooManyRequests, throttledBody, "application/json")
	}
	// The same throttle in a JSON-RPC body under a 503 is read as a 429 is: a gateway that throttles
	// after passing the write on can answer so.
	throttledIn503 := func(t *testing.T) string {
		return answeringUpstream(t, http.StatusServiceUnavailable, `{"jsonrpc":"2.0","id":77,"error":{"code":429,"message":"Too Many Requests"}}`, "application/json")
	}
	refused := func(t *testing.T) string {
		return answeringUpstream(t, http.StatusForbidden, `{"message":"refused"}`, "application/json")
	}
	for _, c := range []struct {
		name      string
		iface     failedReplyInterface
		hashed    bool
		upstreams []func(t *testing.T) string
	}{
		{"jsonrpc: every copy answered 429", evmWrite, true, []func(t *testing.T) string{throttled, throttled}},
		{"jsonrpc: every copy answered 503 with a throttle in JSON-RPC", evmWrite, true, []func(t *testing.T) string{throttledIn503, throttledIn503}},
		{"jsonrpc: a 403 and a 429", evmWrite, true, []func(t *testing.T) string{refused, throttled}},
		{"tendermintrpc: every copy answered 429", tendermintPostWrite, false, []func(t *testing.T) string{throttled, throttled}},
	} {
		t.Run(c.name, func(t *testing.T) {
			upstreams := make([]string, len(c.upstreams))
			for i, upstream := range c.upstreams {
				upstreams[i] = upstream(t)
			}
			txHash := ""
			if c.hashed {
				txHash = evmRawTxKeccak(t)
			}
			requireUnknownWrite(t, startFailedReplyRouter(t, c.iface, upstreams...)(), `77`, txHash)
		})
	}
}

// Transport proof that no byte left the router: HTTP 200, NO_PROVIDER_ANSWER, write_outcome:
// not_sent (MAG-5232 Expected 5, test 8). Main answered with the 502 a read gets.
func TestJSONRPCWrite_NotSentWhenEveryPortRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	read := startFailedReplyRouter(t, evmWrite, refusingUpstream(t), refusingUpstream(t))()
	reply := requireRouterWriteReply(t, read, chainlib.RouterReplyNoProviderAnswer, writeOutcomeNotSent, `77`, evmRawTxKeccak(t))
	require.Equal(t, "No provider answered - this transaction was not sent.", reply.Error.Message)
}

// A JSON-RPC, Tendermint RPC or REST write that was not sent is logged with the status its client
// gets, 200 on JSON-RPC and Tendermint RPC and the router error's own on REST, whether copies went
// out (every port refused: no_answer) or none did (no provider can serve it, or the provider
// router-select-provider named cannot be asked: rejected_before_dispatch). A pin on a provider the
// request's own router-providers-block names cannot be asked either: PROVIDER_UNAVAILABLE, as
// relay_end and the gRPC listener name it (MAG-5131). So is a pin on a provider with no endpoint in
// rotation: selection blocks the provider and refuses the pin as not available, the reply it got
// before MAG-5131 too.
func TestWrite_NotSentIsLoggedWithTheStatusTheClientGets(t *testing.T) {
	rand.InitRandomSeed()
	read := captureRelayEnds(t)
	// blockThePin pins the write to the first primary and blocks it in the same request; pinTheFirst
	// pins it to the first primary alone.
	const (
		blockThePin = "<the first primary, blocked>"
		pinTheFirst = "<the first primary>"
	)
	for _, tc := range writeInterfaceCases {
		if !writeOutcomeStatedOn(tc.apiInterface) {
			continue
		}
		for _, c := range []struct {
			name      string
			primaries []writeUpstream
			pin       string
			outcome   string
			code      chainlib.RouterReplyCode
		}{
			{"every port refused", []writeUpstream{{refuse: true}, {refuse: true}}, "", relayOutcomeNoAnswer, chainlib.RouterReplyNoProviderAnswer},
			{"no provider", nil, "", relayOutcomeRejectedBeforeDispatch, chainlib.RouterReplyNoProviders},
			{"the pinned provider cannot be asked", []writeUpstream{{status: http.StatusOK, body: tc.success}}, "node-y", relayOutcomeRejectedBeforeDispatch, chainlib.RouterReplyProviderUnavailable},
			{"the pinned provider is one the request blocks", []writeUpstream{{status: http.StatusOK, body: tc.success}}, blockThePin, relayOutcomeRejectedBeforeDispatch, chainlib.RouterReplyProviderUnavailable},
			{"the pinned provider has no endpoint in rotation", []writeUpstream{{status: http.StatusOK, body: tc.success, disabled: true}, {status: http.StatusOK, body: tc.success}}, pinTheFirst, relayOutcomeRejectedBeforeDispatch, chainlib.RouterReplyProviderUnavailable},
		} {
			t.Run(tc.name+"/"+c.name, func(t *testing.T) {
				chainParser := tc.parser(t)
				primaries := append([]writeUpstream{}, c.primaries...)
				var names []string
				for i := range primaries {
					primaries[i].name = string(rune('a'+i)) + "-" + t.Name()
					names = append(names, primaries[i].name)
				}
				server := newWriteServer(t, tc, chainParser, primaries, nil, make([]int64, len(primaries)))
				var directives map[string]string
				switch c.pin {
				case "":
				case blockThePin:
					directives = map[string]string{common.SELECT_PROVIDER_HEADER_NAME: names[0], common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: names[0]}
				case pinTheFirst:
					directives = map[string]string{common.SELECT_PROVIDER_HEADER_NAME: names[0]}
				default:
					// Configured but in no pool: the pin is the provider-unavailable reply, not a
					// refused name (MAG-3800).
					server.sessionManager.SetConfiguredProviderNames(append(names, c.pin))
					directives = map[string]string{common.SELECT_PROVIDER_HEADER_NAME: c.pin}
				}

				// HTTP 200 on JSON-RPC and Tendermint RPC; on REST the status of the router error the
				// reply names (MAG-5256).
				wantStatus := http.StatusOK
				if tc.apiInterface == spectypes.APIInterfaceRest {
					wantStatus = restWriteReplyStatus(c.code)
				}
				seen := len(read())
				result, err := sendWriteWithDirectives(t, tc, chainParser, server, directives)
				require.Error(t, err)
				require.Equal(t, wantStatus, result.GetStatusCode())
				require.Equal(t, wantStatus, result.GetClientFacing().UpstreamStatus)
				require.Contains(t, string(result.GetClientFacing().UpstreamBody), `"router_error":"`+c.code.Name+`"`)
				require.Equal(t, writeOutcomeNotSent, writeOutcomeHeader(t, result))
				events := newRelayEndsSince(read, seen)
				require.Len(t, events, 1)
				require.Equal(t, c.outcome, relayEndField(t, events[0], "outcome"))
				require.EqualValues(t, wantStatus, relayEndField(t, events[0], "status"))
			})
		}
	}
}

// A batch holding a write gets a batch reply (JSON-RPC 2.0, section 6), each request answered by its
// kind under its own id, and the outcome header once for the batch: the write the router's reply that
// states its outcome, the read its own compact no-answer error, which says nothing about a
// transaction and carries router_error alone in data. A batch carries no single transaction, so the
// write gets no hash and the no-hash sentence. A notification gets no reply, and a batch of
// notifications gets no body. One object with id null, as the reply to a batch was, is no batch reply
// a client can match to its requests.
func TestJSONRPCWrite_ABatchHoldingAWriteGetsABatchReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	batch := writeIface("jsonrpc batch", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
		`[{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":"w8","method":"eth_sendRawTransaction","params":["`+evmRawTx+`"]}]`)
	throttle := `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limited"}}`
	throttled := func(t *testing.T) []string {
		return []string{answeringUpstream(t, 429, throttle, "application/json"), answeringUpstream(t, 429, throttle, "application/json")}
	}
	noProviderAnswered := `{"jsonrpc":"2.0","id":7,"error":{"code":-32093,"message":"No provider answered this request.","data":{"router_error":"NO_PROVIDER_ANSWER"}}}`
	for _, c := range []struct {
		name         string
		upstreams    func(t *testing.T) []string
		code         chainlib.RouterReplyCode
		outcome      string
		writeMessage func(txHash string) string
		// readObject is the read's object: the node's own answer, or the router's when none came.
		readObject string
	}{
		{
			"every copy answered 429", throttled, chainlib.RouterReplyOutcomeUnknown, writeOutcomeUnknown, unknownWriteMessage,
			`{"jsonrpc":"2.0","id":7,"error":{"code":-32005,"message":"rate limited"}}`,
		},
		{"every port refused", func(t *testing.T) []string {
			return []string{refusingUpstream(t), refusingUpstream(t)}
		}, chainlib.RouterReplyNoProviderAnswer, writeOutcomeNotSent, func(string) string { return "No provider answered - this transaction was not sent." }, noProviderAnswered},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, batch, c.upstreams(t)...)()
			require.Equal(t, http.StatusOK, read.status, read.body)
			// One value per request in the batch's order, the notification included, - for a read
			// (Part I §2, R-O).
			require.Equal(t, "-, -, "+c.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			// The batch is split (MAG-5279): its one write goes as a write alone, so its reply names
			// the transaction's hash, at the write's place in the list.
			hashes := strings.Split(read.header.Get(common.TX_HASH_HEADER_NAME), ", ")
			require.Len(t, hashes, 3)
			require.Equal(t, []string{"-", "-"}, hashes[:2])
			txHash := hashes[2]
			require.NotEqual(t, "-", txHash, "the batch's one write is a write alone, with its hash")
			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply is an array: %s", read.body)
			require.Len(t, replies, 2, "the notification gets no reply")

			readReply, writeReply := replies[0], replies[1]
			require.JSONEq(t, `7`, string(readReply.ID), "each request's own id, in the batch's order")
			require.JSONEq(t, c.readObject, string(batchReplyObjects(t, read)[0]), "the reads go as a read: %s", read.body)

			require.JSONEq(t, `"w8"`, string(writeReply.ID))
			require.Equal(t, c.code.Code, writeReply.Error.Code)
			require.Equal(t, c.writeMessage(txHash), writeReply.Error.Message)
			require.Equal(t, map[string]string{"router_error": c.code.Name, "write_outcome": c.outcome, "guid": read.guid, "tx_hash": txHash}, writeReply.Error.Data)
		})
	}
	t.Run("a batch of notifications", func(t *testing.T) {
		notifications := writeIface("jsonrpc notifications", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
			`[{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["`+evmRawTx+`"]}]`)
		read := startFailedReplyRouter(t, notifications, throttled(t)...)()
		require.Equal(t, http.StatusOK, read.status, read.body)
		require.Empty(t, read.body, "a batch of notifications gets no reply")
		require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	})
}

// The hash is computed with the chain's formula (MAG-5232 Expected 7, test 9): Solana's is the
// transaction's first signature. A chain with no formula here, Bitcoin, gets no Router-Tx-Hash and the
// sentence that tells the client how to find the hash.
func TestJSONRPCWrite_TxHashByChainFormula(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	t.Run("solana: the first signature", func(t *testing.T) {
		signature := make([]byte, solanaSignatureSize)
		for i := range signature {
			signature[i] = byte(i + 1)
		}
		// One signature, then a message the router does not read.
		raw := append(append([]byte{1}, signature...), []byte("message")...)
		for _, encoding := range []struct {
			name, param, config string
		}{
			{"base58, the default", base58Encode(raw), ""},
			{"base64", base64.StdEncoding.EncodeToString(raw), `,{"encoding":"base64"}`},
		} {
			t.Run(encoding.name, func(t *testing.T) {
				iface := writeIface("solana", "SOLANA", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
					`{"jsonrpc":"2.0","id":77,"method":"sendTransaction","params":["`+encoding.param+`"`+encoding.config+`]}`)
				read := startFailedReplyRouter(t, iface,
					answeringUpstream(t, 503, "down", "text/plain"), answeringUpstream(t, 503, "down", "text/plain"))()
				requireUnknownWrite(t, read, `77`, base58Encode(signature))
			})
		}
	})
	t.Run("solana: the longest transaction in base58 names its first signature, a longer text none", func(t *testing.T) {
		signature := bytes.Repeat([]byte{0xab}, solanaSignatureSize)
		// One signature, then a message the router does not read, to Solana's largest transaction in
		// base58, 1232 bytes; then the same with 400 bytes more, longer than base58MaxTextLength.
		longest := append(append([]byte{1}, signature...), bytes.Repeat([]byte{0xff}, 1232-1-solanaSignatureSize)...)
		longer := append(bytes.Clone(longest), bytes.Repeat([]byte{0xff}, 400)...)
		require.LessOrEqual(t, len(base58Encode(longest)), base58MaxTextLength, "the case under test")
		require.Greater(t, len(base58Encode(longer)), base58MaxTextLength, "the case under test")
		for _, c := range []struct {
			name   string
			raw    []byte
			txHash string
		}{
			{"1232 bytes", longest, base58Encode(signature)},
			{"longer than base58MaxTextLength", longer, ""},
		} {
			t.Run(c.name, func(t *testing.T) {
				iface := writeIface("solana", "SOLANA", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
					`{"jsonrpc":"2.0","id":77,"method":"sendTransaction","params":["`+base58Encode(c.raw)+`"]}`)
				read := startFailedReplyRouter(t, iface,
					answeringUpstream(t, 503, "down", "text/plain"), answeringUpstream(t, 503, "down", "text/plain"))()
				requireUnknownWrite(t, read, `77`, c.txHash)
			})
		}
	})
	t.Run("evm: a blob transaction's hash leaves its sidecar out", func(t *testing.T) {
		blob := hexutil.MustDecode(rywGethVectors[5].raw)
		wrapped, err := rlp.EncodeToBytes([]interface{}{
			rlp.RawValue(blob[1:]), [][]byte{make([]byte, 64)}, [][]byte{make([]byte, 48)}, [][]byte{make([]byte, 48)},
		})
		require.NoError(t, err)
		iface := writeIface("evm blob", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
			`{"jsonrpc":"2.0","id":77,"method":"eth_sendRawTransaction","params":["`+hexutil.Encode(append([]byte{0x03}, wrapped...))+`"]}`)
		read := startFailedReplyRouter(t, iface,
			answeringUpstream(t, 503, "down", "text/plain"), answeringUpstream(t, 503, "down", "text/plain"))()
		requireUnknownWrite(t, read, `77`, rywGethVectors[5].hash)
	})
	t.Run("evm: a ZKsync EIP-712 transaction, whose hash is not of its bytes, gets none", func(t *testing.T) {
		iface := writeIface("zksync eip-712", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
			`{"jsonrpc":"2.0","id":77,"method":"eth_sendRawTransaction","params":["`+zkSyncEraEIP712Raw+`"]}`)
		read := startFailedReplyRouter(t, iface,
			answeringUpstream(t, 503, "down", "text/plain"), answeringUpstream(t, 503, "down", "text/plain"))()
		requireUnknownWrite(t, read, `77`, "")
		require.Contains(t, read.body, "Look up this transaction by the hash of your signed bytes before signing anything new.")
	})
	t.Run("bitcoin: no formula, no hash", func(t *testing.T) {
		read := startFailedReplyRouter(t, bitcoinWrite,
			answeringUpstream(t, 503, "down", "text/plain"), answeringUpstream(t, 503, "down", "text/plain"))()
		requireUnknownWrite(t, read, `77`, "")
		require.Contains(t, read.body, "Look up this transaction by the hash of your signed bytes before signing anything new.")
	})
}

// Tendermint RPC gets the same replies (Part IV Appendix F), a GET included: a GET has no id, and
// its reply carries -1 (Part I R-C). Tendermint has no hash formula here.
func TestTendermintWrite_UnknownOutcomeIsTheRoutersReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	for _, c := range []struct {
		iface failedReplyInterface
		id    string
	}{
		{tendermintPostWrite, `77`},
		{tendermintGetWrite, `-1`},
	} {
		t.Run(c.iface.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, c.iface,
				answeringUpstream(t, 503, "down", "text/plain"), answeringUpstream(t, 503, "down", "text/plain"))()
			requireUnknownWrite(t, read, c.id, "")
		})
	}
}

// A Tendermint broadcast_tx_commit that a node did not see committed within its timeout passed
// CheckTx and may still land: CometBFT answers it -32603 with "timed out waiting for tx to be included
// in a block", under HTTP 500 on a GET. So may a copy that found the transaction already in the
// node's cache, which can be this very write landed through another copy. Neither is the node's
// answer that it did not run the write, so the write is unknown, not the raw 500. The -32001 row of
// TestJSONRPCWrite_AGatewaysJSONRPCErrorUnderA5xxIsNotTheNodesAnswer is the control on JSON-RPC.
func TestTendermintWrite_ACommitThatMayStillLandIsUnknown(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	commit := writeIface("tendermintrpc GET commit", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.MethodGet, "/broadcast_tx_commit?tx=0x1234", "")
	const (
		commitTimeout = `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"timed out waiting for tx to be included in a block"}}`
		inCache       = `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"tx already exists in cache"}}`
	)
	for _, c := range []struct {
		name   string
		bodies [2]string
	}{
		{"every copy timed out waiting for the commit", [2]string{commitTimeout, commitTimeout}},
		{"a commit timeout beside a transaction already in the cache", [2]string{commitTimeout, inCache}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, commit,
				answeringUpstream(t, 500, c.bodies[0], "application/json"), answeringUpstream(t, 500, c.bodies[1], "application/json"))()
			requireUnknownWrite(t, read, `-1`, "")
		})
	}
}

// A Tendermint RPC batch holding a write gets a batch reply as a JSON-RPC one does
// (TestJSONRPCWrite_ABatchHoldingAWriteGetsABatchReply): each request under its own id, the write with
// the outcome reply and the read with the router's no-answer error.
func TestTendermintWrite_ABatchHoldingAWriteGetsABatchReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	batch := writeIface("tendermintrpc batch", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.MethodPost, "/",
		`[{"jsonrpc":"2.0","id":7,"method":"status","params":{}},{"jsonrpc":"2.0","id":"w8","method":"broadcast_tx_sync","params":{"tx":"dHg="}}]`)
	throttle := `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limited"}}`
	read := startFailedReplyRouter(t, batch, answeringUpstream(t, 429, throttle, "application/json"), answeringUpstream(t, 429, throttle, "application/json"))()
	require.Equal(t, http.StatusOK, read.status, read.body)
	require.Equal(t, "-, "+writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	var replies []routerWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply is an array: %s", read.body)
	require.Len(t, replies, 2)
	// The batch is split (MAG-5279): the read goes as a read, and gets the node's own answer under its
	// id; the write gets the router's reply for a write whose outcome is unknown.
	require.JSONEq(t, `{"jsonrpc":"2.0","id":7,"error":{"code":-32005,"message":"rate limited"}}`, string(batchReplyObjects(t, read)[0]))
	require.JSONEq(t, `"w8"`, string(replies[1].ID))
	require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, replies[1].Error.Code)
	require.Equal(t, writeOutcomeUnknown, replies[1].Error.Data["write_outcome"])
}

// The Tendermint RPC listener's reply to a batch whose pin cannot be used, before any provider is
// asked, is the router's own PROVIDER_UNAVAILABLE once for each request that has an id, under that id
// (MAG-5247), at main's status. It used to be the bare text "Internal Error".
func TestTendermintListenerError_ABatchGetsOneReplyPerRequestWithAnID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	batch := writeIface("tendermintrpc batch", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.MethodPost, "/",
		`[{"jsonrpc":"2.0","id":1,"method":"status","params":{}},{"jsonrpc":"2.0","method":"health","params":{}},{"jsonrpc":"2.0","id":"x","method":"health","params":{}}]`)
	batch.headers = map[string]string{common.SELECT_PROVIDER_HEADER_NAME: "no-such-provider"}
	read := startFailedReplyRouter(t, batch, answeringUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{}}`, "application/json"))()
	require.Equal(t, http.StatusInternalServerError, read.status, read.body)
	var replies []routerWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply: %s", read.body)
	require.Len(t, replies, 2, "the notification gets no reply: %s", read.body)
	for i, id := range []string{`1`, `"x"`} {
		require.JSONEq(t, id, string(replies[i].ID))
		require.Equal(t, chainlib.RouterReplyProviderUnavailable.Code, replies[i].Error.Code)
		require.Equal(t, read.guid, replies[i].Error.Data["guid"])
	}
}

// A status the registry reads as one that may have reached the node, a gateway's 502 or 504,
// Cloudflare's 522 or 524, or a 5xx no status row names, is read by its status, whatever its body, as a
// 429 is: the copy may have run. With every copy answered so, the write is unknown, and the client
// gets the router's OUTCOME_UNKNOWN reply (MAG-5232 Expected 1 and 4), not the node's status. Under a
// 500 or a 503 the node's own verdict goes back as it came
// (TestJSONRPCWrite_ANodesJSONRPCReplyIsForwardedAsToday).
func TestJSONRPCWrite_AStatusThatMayHaveReachedTheNodeIsUnknown(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const (
		insufficientFunds = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
		invalidParams     = `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"invalid argument 0: hex string has odd length"}}`
	)
	hash := evmRawTxKeccak(t)
	for _, c := range []struct {
		name   string
		status int
		body   string
	}{
		{"insufficient funds under a 502", http.StatusBadGateway, insufficientFunds},
		{"insufficient funds under a 504", http.StatusGatewayTimeout, insufficientFunds},
		{"insufficient funds under a 522", 522, insufficientFunds},
		{"insufficient funds under a 524", 524, insufficientFunds},
		{"insufficient funds under a 507, a 5xx no status row names", http.StatusInsufficientStorage, insufficientFunds},
		{"the caller's invalid params under a 502", http.StatusBadGateway, invalidParams},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, evmWrite,
				answeringUpstream(t, c.status, c.body, "application/json"), answeringUpstream(t, c.status, c.body, "application/json"))()
			requireUnknownWrite(t, read, `77`, hash)
		})
	}
}

// The same copy beside a node's answer under a 2xx (MAG-5232 test 10, main's handling) makes the write
// unknown too, whatever its body. The copy is filed by its sender's verdict, read from its body where
// the rulebook says the body decides (MAG-6556: a 504 carrying -32603 is NODE_INTERNAL_ERROR), and
// the unclear-write check reads it by its status (writeCopyReading). Under a 500 or a 503 the same
// body is the node's own answer, as before: the 2xx copy's reply goes back as it came.
func TestJSONRPCWrite_AStatusThatMayHaveReachedTheNodeIsUnknownBesideANodesAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const (
		insufficientFunds = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
		internalError     = `{"jsonrpc":"2.0","id":77,"error":{"code":-32603,"message":"internal error"}}`
		invalidParams     = `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"invalid argument 0: hex string has odd length"}}`
	)
	hash := evmRawTxKeccak(t)
	for _, c := range []struct {
		name    string
		status  int
		body    string
		unknown bool
	}{
		{"-32603 under a 502", http.StatusBadGateway, internalError, true},
		{"-32603 under a 504", http.StatusGatewayTimeout, internalError, true},
		{"-32603 under a 522", 522, internalError, true},
		{"-32603 under a 524", 524, internalError, true},
		{"-32603 under a 507, a 5xx no status row names", http.StatusInsufficientStorage, internalError, true},
		{"the caller's invalid params under a 502", http.StatusBadGateway, invalidParams, true},
		{"-32603 under a 500", http.StatusInternalServerError, internalError, false},
		{"-32603 under a 503", http.StatusServiceUnavailable, internalError, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, evmWrite,
				answeringUpstream(t, http.StatusOK, insufficientFunds, "application/json"),
				delayedUpstream(t, 50*time.Millisecond, c.status, c.body))()
			if c.unknown {
				requireUnknownWrite(t, read, `77`, hash)
				return
			}
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, insufficientFunds, read.body, "the node's answer under its 2xx, as it came")
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		})
	}
}

// 955-15, rulebook Part I R-A and section 1: a batch with a member that names no method (null, or
// an object with no method) beside a write is relayed, as main relays such a member. Such a member is an element the router
// can see is not a valid Request object: it goes to the node as the caller wrote it, and a node's
// -32600 for it is the caller's error. Here every node answers 503, so the client gets the router's
// own batch reply: the write's OUTCOME_UNKNOWN under its id, since a copy went out, and nothing for the
// member, which has no id (the router answers each request of a batch that has one, jsonRPCReplyTo).
// Router-Write-Outcome carries one value per member in the batch's order, "-" for the member that is
// no write (MAG-5279; TestWriteBatchReply_EveryWriteGetsItsFullReplyAndEveryReadACompactOne).
func TestJSONRPCWrite_ABatchWithAMemberThatNamesNoMethodIsRelayed(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, member := range []string{"null", "{}"} {
		t.Run(member, func(t *testing.T) {
			body := `[{"jsonrpc":"2.0","id":"w1","method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]},` + member + `]`
			batch := writeIface("jsonrpc batch with a "+member+" member", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", body)
			var received atomic.Value
			down := `{"message":"no healthy upstream"}`
			recordingUpstream := func() string {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					sent, _ := io.ReadAll(r.Body)
					received.Store(string(sent))
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(down))
				}))
				t.Cleanup(upstream.Close)
				return upstream.URL
			}
			read := startFailedReplyRouter(t, batch, recordingUpstream(), recordingUpstream())()
			sent, _ := received.Load().(string)
			// The write goes under an id the router assigns (MAG-5279): compare under the caller's.
			require.Equal(t, body, string(echoRequestIDs([]byte(body), []byte(sent))), "the node gets the batch as the caller wrote it, the member included")
			require.Equal(t, http.StatusOK, read.status, read.body)
			var replies []routerWriteReply
			require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply is an array: %s", read.body)
			require.Len(t, replies, 1, "the member has no id, so no reply of its own: %s", read.body)
			require.JSONEq(t, `"w1"`, string(replies[0].ID))
			require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, replies[0].Error.Code, read.body)
			require.Equal(t, writeOutcomeUnknown+", -", read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		})
	}
}

// A batch with a UTF-8 byte order mark in front is read as the parser reads it, the mark dropped: a
// batch reply, each request with an id under its id.
func TestJSONRPCWrite_ABatchWithAByteOrderMarkGetsABatchReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	batch := writeIface("jsonrpc batch with a byte order mark", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
		"\xef\xbb\xbf"+`[{"jsonrpc":"2.0","id":"w1","method":"eth_sendRawTransaction","params":["`+evmRawTx+`"]},{"jsonrpc":"2.0","id":7,"method":"eth_blockNumber","params":[]}]`)
	down := `{"message":"no healthy upstream"}`
	read := startFailedReplyRouter(t, batch, answeringUpstream(t, 503, down, "application/json"), answeringUpstream(t, 503, down, "application/json"))()
	require.Equal(t, http.StatusOK, read.status, read.body)
	var replies []routerWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &replies), "a batch reply is an array: %s", read.body)
	require.Len(t, replies, 2, read.body)
	require.JSONEq(t, `"w1"`, string(replies[0].ID))
	require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, replies[0].Error.Code)
	require.JSONEq(t, `7`, string(replies[1].ID))
	require.Equal(t, chainlib.RouterReplyNoProviderAnswer.Code, replies[1].Error.Code)
}

// A batch that holds a write and takes an add-on the write does not need is refused before anything
// is sent: no upstream is asked, and the refusal is Part I R-C's for a refused batch
// (requireRefusedWriteBatch). A batch whose reads need no add-on, and a write alone, are sent as before.
func TestJSONRPCWrite_ABatchWithAWriteAndAnAddOnRequestIsRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const down = `{"message":"no healthy upstream"}`
	write := `{"jsonrpc":"2.0","id":"w1","method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
	countingUpstream := func(t *testing.T, hits *atomic.Int64) string {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(down))
		}))
		t.Cleanup(upstream.Close)
		return upstream.URL
	}
	send := func(t *testing.T, body string) (failedReplyClientRead, int64) {
		var hits atomic.Int64
		iface := writeIface("jsonrpc batch", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", body)
		read := startFailedReplyRouter(t, iface, countingUpstream(t, &hits), countingUpstream(t, &hits))()
		time.Sleep(100 * time.Millisecond)
		return read, hits.Load()
	}
	for _, c := range []struct {
		name, read string
	}{
		{"trace_get", `{"jsonrpc":"2.0","id":7,"method":"trace_get","params":["0x5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6",["0x0"]]}`},
		{"debug_getRawBlock", `{"jsonrpc":"2.0","id":7,"method":"debug_getRawBlock","params":["0x1"]}`},
	} {
		t.Run("refused: a write beside "+c.name, func(t *testing.T) {
			read, hits := send(t, "["+c.read+","+write+"]")
			require.Zero(t, hits, "nothing is sent")
			requireRefusedWriteBatch(t, read, "-, not_sent")
		})
	}
	t.Run("sent: a write beside a read that needs no add-on", func(t *testing.T) {
		read, hits := send(t, `[{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]},`+write+`]`)
		require.NotZero(t, hits)
		require.Equal(t, "-, "+writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), read.body)
	})
	t.Run("sent: a write alone", func(t *testing.T) {
		read, hits := send(t, write)
		require.NotZero(t, hits)
		requireUnknownWrite(t, read, `"w1"`, evmRawTxKeccak(t))
	})
}

// What the ticket leaves as it is (MAG-5232 tests 10 and 11). A node's 2xx JSON-RPC reply is
// forwarded as today with no Router-Write-Outcome until the chain's write rows ship, and beside a 503
// main's handling stays: the client gets "nonce too low" as the node sent it. An EVM send that a
// copy served, or answered "already known", is accepted instead (MAG-5242,
// write_outcome_evm_accepted_test.go). A node's own answer under a status on every copy goes back as
// it came too, since no copy may have run: the chain's verdict ("insufficient funds", Solana's -32002,
// its failed preflight) and a method the node does not serve (-32601 under a 404 or a 405).
func TestJSONRPCWrite_ANodesJSONRPCReplyIsForwardedAsToday(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const nonceTooLow = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"nonce too low"}}`
	const insufficientFunds = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
	const methodNotFound = `{"jsonrpc":"2.0","id":77,"error":{"code":-32601,"message":"Method not found"}}`
	const solanaPreflight = `{"jsonrpc":"2.0","id":77,"error":{"code":-32002,"message":"Transaction simulation failed: Blockhash not found"}}`
	everyCopy := func(status int, body string) func(t *testing.T) []string {
		return func(t *testing.T) []string {
			return []string{answeringUpstream(t, status, body, "application/json"), answeringUpstream(t, status, body, "application/json")}
		}
	}
	solanaWrite := writeIface("solana", "SOLANA", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
		`{"jsonrpc":"2.0","id":77,"method":"sendTransaction","params":["`+base58Encode(make([]byte, 65))+`"]}`)
	for _, c := range []struct {
		name       string
		iface      failedReplyInterface
		upstreams  func(t *testing.T) []string
		wantStatus int
		wantBody   string
	}{
		{"nonce too low beside a 503", evmWrite, func(t *testing.T) []string {
			return []string{answeringUpstream(t, 200, nonceTooLow, "application/json"), answeringUpstream(t, 503, "down", "text/plain")}
		}, http.StatusOK, nonceTooLow},
		{"insufficient funds under a 503 on every copy", evmWrite, everyCopy(503, insufficientFunds), http.StatusServiceUnavailable, insufficientFunds},
		{"-32601 under a 404 on every copy", evmWrite, everyCopy(404, methodNotFound), http.StatusNotFound, methodNotFound},
		{"-32601 under a 405 on every copy", evmWrite, everyCopy(405, methodNotFound), http.StatusMethodNotAllowed, methodNotFound},
		{"Solana's -32002 under a 500 on every copy", solanaWrite, everyCopy(500, solanaPreflight), http.StatusInternalServerError, solanaPreflight},
		{"insufficient funds under a 500 on every copy", evmWrite, everyCopy(500, insufficientFunds), http.StatusInternalServerError, insufficientFunds},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, c.iface, c.upstreams(t)...)()
			require.Equal(t, c.wantStatus, read.status)
			require.JSONEq(t, c.wantBody, read.body)
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		})
	}
}

// A request whose own router-providers-block excludes every provider (MAG-5247). Part I R-C and R-Q:
// "lava-providers-block blocks every provider the request could be sent to ... PROVIDER_UNAVAILABLE
// (not_sent on a write)". A block of every provider is no refused request: a write gets the router's
// not-sent write reply, HTTP 200 (Part IV section 4), with PROVIDER_UNAVAILABLE; a read gets the
// router's PROVIDER_UNAVAILABLE at the pin's status, 500. relay_end names PROTOCOL_PROVIDER_UNAVAILABLE,
// as for the pinned case, records the status the client got, and the outcome rejected_before_dispatch:
// the caller's own block counts against neither a provider nor the router (Part I R-0.3). Round 2 gave
// the write NO_PROVIDERS and round 3 refused the read with 400 REQUEST_REFUSED (2b r3); REST still
// refuses both (400, #919's merged behaviour for ticket 5255).
//
// No copy leaves. A write pinned to a provider name the router does not have stays a 400
// REQUEST_REFUSED that states not_sent (chainlib's TestJSONRPCFailedRelayReply_ARefusedWriteStatesNotSent).
func TestJSONRPCWrite_ABlockOfEveryProviderGetsTheNotSentWriteReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	for _, c := range []struct {
		iface  failedReplyInterface
		id     string
		txHash func(t *testing.T) string
	}{
		{evmWrite, `77`, evmRawTxKeccak},
		{tendermintPostWrite, `77`, func(*testing.T) string { return "" }},
		{tendermintGetWrite, `-1`, func(*testing.T) string { return "" }},
	} {
		t.Run(c.iface.name, func(t *testing.T) {
			iface := c.iface
			iface.headers = map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1"}
			upstream := newMethodRecordingUpstream(t, `{"jsonrpc":"2.0","id":77,"result":"0xabc"}`)
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, iface, upstream.url)()
			require.Empty(t, upstream.received(), "no copy leaves")
			reply := requireRouterWriteReply(t, read, chainlib.RouterReplyProviderUnavailable, writeOutcomeNotSent, c.id, c.txHash(t))
			require.Equal(t, "No provider this request could be sent to can be asked - this transaction was not sent.", reply.Error.Message)
			lines := relayEnds()
			require.Len(t, lines, 1)
			require.Equal(t, common.RouterErrorProviderUnavailable.Name, gjson.Get(lines[0], "error_code").String(), lines[0])
			require.EqualValues(t, http.StatusOK, gjson.Get(lines[0], "status").Int(), lines[0])
			require.Equal(t, relayOutcomeRejectedBeforeDispatch, gjson.Get(lines[0], "outcome").String(), "neither the router's fault nor a provider's: %s", lines[0])
			require.Empty(t, gjson.Get(lines[0], "attempts").Array(), "no provider was asked: %s", lines[0])
		})
	}
	for _, iface := range failedReplyInterfaces() {
		if !iface.jsonRpcShape {
			continue
		}
		t.Run(iface.name+"/read", func(t *testing.T) {
			iface.headers = map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1"}
			upstream := newMethodRecordingUpstream(t, `{"jsonrpc":"2.0","id":77,"result":"0x1"}`)
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, iface, upstream.url)()
			require.Empty(t, upstream.received(), "no provider is asked")
			require.Equal(t, http.StatusInternalServerError, read.status, read.body)
			require.Equal(t, int64(chainlib.RouterReplyProviderUnavailable.Code), gjson.Get(read.body, "error.code").Int(), read.body)
			require.Equal(t, chainlib.RouterReplyProviderUnavailable.Name, gjson.Get(read.body, "error.data.router_error").String(), read.body)
			require.Equal(t, chainlib.ProvidersBlockedMessage, gjson.Get(read.body, "error.message").String(), read.body)
			require.Equal(t, `77`, gjson.Get(read.body, "id").Raw, "under the caller's id")
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "a read states no outcome")
			lines := relayEnds()
			require.Len(t, lines, 1)
			require.Equal(t, common.RouterErrorProviderUnavailable.Name, gjson.Get(lines[0], "error_code").String(), lines[0])
			require.EqualValues(t, http.StatusInternalServerError, gjson.Get(lines[0], "status").Int(), lines[0])
			require.Equal(t, relayOutcomeRejectedBeforeDispatch, gjson.Get(lines[0], "outcome").String(), "neither the router's fault nor a provider's: %s", lines[0])
			require.Empty(t, gjson.Get(lines[0], "attempts").Array(), "no provider was asked: %s", lines[0])
		})
	}
}
