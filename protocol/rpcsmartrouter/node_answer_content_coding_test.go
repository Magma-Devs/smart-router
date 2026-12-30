package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// A node's answer under any status but a 2xx, sent in a content coding, is decoded by its
// sender before anything reads it (routersession.HTTPDirectRPCResponse.DecodeAnswer). Every reading
// of it, the ones that decide whether it is served as the node's own reply included, reads the node's
// text, so the answer is its plain twin, the same answer sent in no coding: the same verdict, the
// same way, and the same reply, decoded, without a Content-Encoding. An answer the router cannot
// decode is not forwarded, and another provider is asked.

// inCodings is body sent in codings, a Content-Encoding value: its codings applied in the order it
// names them. "" is no coding.
func inCodings(t *testing.T, body []byte, codings string) []byte {
	t.Helper()
	sent := body
	for _, coding := range strings.Split(codings, ",") {
		switch strings.TrimSpace(coding) {
		case "":
		case "gzip":
			sent = fasthttp.AppendGzipBytes(nil, sent)
		case "deflate":
			sent = fasthttp.AppendDeflateBytes(nil, sent)
		case "br":
			sent = fasthttp.AppendBrotliBytes(nil, sent)
		case "zstd":
			sent = fasthttp.AppendZstdBytes(nil, sent)
		default:
			t.Fatalf("setup: no encoder for %q", coding)
		}
	}
	return sent
}

// nodeAnswersCoded answers every request with status and sent, under the Content-Encoding codings
// ("" for none), and counts the requests in arrivals. An answer in no coding goes under the id the
// request carries (echoRequestIDs).
func nodeAnswersCoded(t *testing.T, status int, sent []byte, codings string, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, _ := io.ReadAll(r.Body)
		arrivals.Add(1)
		answer := sent
		w.Header().Set("Content-Type", "application/json")
		if codings != "" {
			w.Header().Set("Content-Encoding", codings)
		} else {
			answer = echoRequestIDs(request, sent)
		}
		w.WriteHeader(status)
		_, _ = w.Write(answer)
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// malformedHashRowSection is an errors section whose REST read row reads a 404 that says "Invalid or
// malformed" as the caller's mistake.
const malformedHashRowSection = `{"schema_version": 1,
	"shapes": [{"id": "blockfrost.error", "interface": "rest", "code": "/status_code", "message": "/message",
		"source": "https://github.com/blockfrost/openapi/tree/v0.1.93/src/responses/errors"}],
	"rows": [{"id": "test.malformed_hash", "interface": "rest", "scope": "read", "status": 404, "code": 404,
		"contains": "Invalid or malformed", "error": "USER_INVALID_PARAMS", "source": "test"}]}`

// nodeAnswerCase is a node's answer to a read that a relay does not fail on by its status, a 4xx or
// a 501, on one interface, beside a healthy backup's answer.
type nodeAnswerCase struct {
	name    string
	iface   failedReplyInterface
	rows    func(t *testing.T)
	status  int
	body    string
	healthy string
}

// nodeAnswerCases are the answers TestANodeAnswerInACodingIsItsPlainTwin and
// TestANodeAnswerTheRouterCannotDecodeIsNotForwarded send, on every HTTP interface.
func nodeAnswerCases() []nodeAnswerCase {
	ifaces := map[string]failedReplyInterface{}
	for _, iface := range failedReplyInterfaces() {
		ifaces[iface.name] = iface
	}
	// REST reads a bare 4xx by its status (a 400 is the caller's mistake, a 404 is asked of another
	// provider), so one case is a 404 a chain row reads by its body, with the rows acting on reads.
	cardano := failedReplyInterface{
		name: "rest", chainID: "CARDANO", apiInterface: spectypes.APIInterfaceRest, parser: cardanoRESTParser,
		method: http.MethodGet, path: "/blocks/100", restShape: true,
	}
	cardanoRows := func(t *testing.T) {
		var section spectypes.ErrorsSection
		require.NoError(t, json.Unmarshal([]byte(malformedHashRowSection), &section))
		policy := common.NewChainErrorPolicy("CARDANO", &section, true)
		require.NotNil(t, policy)
		common.RegisterChainErrorPolicy("CARDANO", policy)
		t.Cleanup(func() { common.RegisterChainErrorPolicy("CARDANO", nil) })
		withStage(t, common.SpecRowsStageReads)
	}
	const graphQLMistake = `{"data":null,"errors":[{"message":"Unknown field","extensions":{"code":"GRAPHQL_VALIDATION_FAILED"}}]}`
	const graphQLAnswer = `{"data":{"chainIdentifier":"35834a8a"}}`
	const cosmosBlock = `{"block_id":{"hash":"abc"},"block":{"header":{"height":"17"}}}`
	return []nodeAnswerCase{
		{
			name: "jsonrpc 400", iface: ifaces["jsonrpc"], status: http.StatusBadRequest,
			body:    `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"invalid argument 0: hex string without 0x prefix"}}`,
			healthy: `{"jsonrpc":"2.0","id":77,"result":"0x10"}`,
		},
		{
			name: "tendermintrpc 400", iface: ifaces["tendermintrpc"], status: http.StatusBadRequest,
			body:    `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"Invalid params","data":"error converting json params to arguments"}}`,
			healthy: `{"jsonrpc":"2.0","id":77,"result":{"sync_info":{"latest_block_height":"16"}}}`,
		},
		{
			name: "rest 400", iface: ifaces["rest"], status: http.StatusBadRequest,
			body: `{"code":3,"message":"invalid height","details":[]}`, healthy: cosmosBlock,
		},
		{
			name: "rest 501", iface: ifaces["rest"], status: http.StatusNotImplemented,
			body: `{"code":12,"message":"Not Implemented","details":[]}`, healthy: cosmosBlock,
		},
		{
			name: "rest 404 a chain row reads", iface: cardano, rows: cardanoRows, status: http.StatusNotFound,
			body:    `{"error":"Not Found","message":"Invalid or malformed block hash.","status_code":404}`,
			healthy: `{"hash":"abc","height":100}`,
		},
		{name: "graphql 400", iface: ifaces["graphql"], status: http.StatusBadRequest, body: graphQLMistake, healthy: graphQLAnswer},
		{name: "graphql 501", iface: ifaces["graphql"], status: http.StatusNotImplemented, body: graphQLMistake, healthy: graphQLAnswer},
	}
}

// nodeAnswerRead is what the client read, and how many requests each node got, when the primary
// answered with sent under codings and a healthy node was the backup.
type nodeAnswerRead struct {
	read                      failedReplyClientRead
	primaryAsked, backupAsked int32
}

func readNodeAnswer(t *testing.T, tc nodeAnswerCase, sent []byte, codings string) nodeAnswerRead {
	t.Helper()
	if tc.rows != nil {
		tc.rows(t)
	}
	withFreshRelayHoldoff(t)
	var primaryAsked, backupAsked atomic.Int32
	primary := nodeAnswersCoded(t, tc.status, sent, codings, &primaryAsked)
	backup := nodeAnswersCoded(t, http.StatusOK, []byte(tc.healthy), "", &backupAsked)
	send, _ := startFailedReplyRouterWithTiers(t, tc.iface, []string{primary}, []string{backup})
	read := send()
	return nodeAnswerRead{read: read, primaryAsked: primaryAsked.Load(), backupAsked: backupAsked.Load()}
}

// A node's answer under a 4xx, or a 501, which a relay does not fail on by its status, is its plain
// twin in every coding the router decodes, on every interface: whatever the answer in no coding gets
// (served as the node's own, or asked of the backup), the same answer in br, zstd, deflate, a lone
// gzip or gzip then br gets too, and a reply that forwards it sends the same body, decoded, without a
// Content-Encoding. The node that sends it is the only primary, so it is asked first, and a healthy
// node is the backup.
func TestANodeAnswerInACodingIsItsPlainTwin(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range nodeAnswerCases() {
		t.Run(tc.name, func(t *testing.T) {
			var plain nodeAnswerRead
			t.Run("no coding", func(t *testing.T) {
				plain = readNodeAnswer(t, tc, []byte(tc.body), "")
				require.EqualValues(t, 1, plain.primaryAsked, "the primary is asked first")
			})
			if plain.read.status == 0 {
				t.Fatal("setup: the plain twin was not read")
			}
			for _, codings := range []string{"br", "zstd", "deflate", "gzip", "gzip, br"} {
				t.Run(codings, func(t *testing.T) {
					coded := readNodeAnswer(t, tc, inCodings(t, []byte(tc.body), codings), codings)
					require.EqualValues(t, 1, coded.primaryAsked, "the primary is asked first")
					require.Equal(t, plain.read.status, coded.read.status, coded.read.body)
					require.Equal(t, plain.backupAsked, coded.backupAsked, "the backup is asked as for the plain twin")
					require.Equal(t, plain.read.nodeError, coded.read.nodeError, "router-identified-node-error")
					require.Equal(t, plain.read.contentType, coded.read.contentType)
					require.Empty(t, coded.read.header.Values("Content-Encoding"), "the reply names no coding")
					if plain.backupAsked == 0 {
						require.Equal(t, plain.read.body, coded.read.body, "the node's answer, decoded")
					} else {
						require.JSONEq(t, tc.healthy, coded.read.body, "the backup's answer")
					}
				})
			}
		})
	}
}

// nodeAnswerURLEcho is a node url with a key in its path, as a node may repeat the url it was called
// on in an error's message.
const nodeAnswerURLEcho = "https://node.example/v2/0123456789abcdef0123456789abcdef"

// A node's answer that the router serves as the node's own reply goes back masked in every coding
// the router decodes, as its plain twin does: a url's key the node repeats in its message is masked
// in the decoded text, as it is in a failed answer's
// (TestJSONRPCListener_AnEncodedFailedAnswerGoesBackDecoded). An answer the router asks the backup
// about instead is not served, so only the answers it serves are read.
func TestANodeAnswerInACodingIsMaskedAsItsPlainTwin(t *testing.T) {
	rand.InitRandomSeed()
	const key = "0123456789abcdef0123456789abcdef"
	for _, tc := range nodeAnswerCases() {
		at := strings.Index(tc.body, `"message":"`)
		require.GreaterOrEqual(t, at, 0, "setup: %s has a message to repeat the url in", tc.name)
		rest := tc.body[at+len(`"message":"`):]
		end := strings.Index(rest, `"`)
		require.GreaterOrEqual(t, end, 0, "setup: %s's message ends", tc.name)
		message := rest[:end]
		tc.body = tc.body[:at] + `"message":"` + nodeAnswerURLEcho + ": " + rest
		t.Run(tc.name, func(t *testing.T) {
			plain := readNodeAnswer(t, tc, []byte(tc.body), "")
			if plain.backupAsked != 0 {
				t.Skip("the backup answers: the node's answer is not served")
			}
			require.Contains(t, plain.read.body, message, "setup: the plain twin is the node's answer")
			require.NotContains(t, plain.read.body, key, "setup: the plain twin is masked")
			for _, codings := range []string{"br", "zstd", "deflate", "gzip", "gzip, br"} {
				t.Run(codings, func(t *testing.T) {
					coded := readNodeAnswer(t, tc, inCodings(t, []byte(tc.body), codings), codings)
					require.Zero(t, coded.backupAsked, "served, as its plain twin is")
					require.Empty(t, coded.read.header.Values("Content-Encoding"), "the reply names no coding")
					require.Equal(t, plain.read.body, coded.read.body, "the node's answer, decoded and masked")
					require.NotContains(t, coded.read.body, key)
				})
			}
		})
	}
}

// A node's answer under a 4xx, or a 501, that the router cannot decode is not read, on every
// interface: a coding the router does not decode on a body that is not JSON, a body that does not
// decode as its header says, and one whose decode runs past the bound (1 MiB across its codings).
// The backup is asked, and the client gets its answer. With no backup, the client gets the reply it
// gets when the transport cannot read an answer (a lone gzip past the bound): the router's own, in
// JSON and in no coding, never the node's bytes. On JSON-RPC, Tendermint RPC and REST that is the
// router's NO_PROVIDER_ANSWER under a 502.
func TestANodeAnswerTheRouterCannotDecodeIsNotForwarded(t *testing.T) {
	rand.InitRandomSeed()
	pastTheBound := bytes.Repeat([]byte("a"), 1<<20+1)
	aloneRead := func(t *testing.T, tc nodeAnswerCase, sent []byte, codings string) failedReplyClientRead {
		t.Helper()
		if tc.rows != nil {
			tc.rows(t)
		}
		withFreshRelayHoldoff(t)
		var asked atomic.Int32
		send := startFailedReplyRouter(t, tc.iface, nodeAnswersCoded(t, tc.status, sent, codings, &asked))
		read := send()
		require.NotZero(t, asked.Load())
		return read
	}
	for _, tc := range nodeAnswerCases() {
		var unreadable failedReplyClientRead
		t.Run(tc.name+", the transport cannot read it", func(t *testing.T) {
			unreadable = aloneRead(t, tc, inCodings(t, pastTheBound, "gzip"), "gzip")
			require.Empty(t, unreadable.header.Values("Content-Encoding"), "the router's own reply")
			require.True(t, json.Valid([]byte(unreadable.body)), "the router's JSON: %q", unreadable.body)
			if tc.iface.name != "graphql" {
				require.Equal(t, http.StatusBadGateway, unreadable.status, unreadable.body)
				require.Contains(t, unreadable.body, "NO_PROVIDER_ANSWER")
			}
		})
		if unreadable.status == 0 {
			t.Fatal("setup: the transport's unreadable answer was not read")
		}
		for _, undecodable := range []struct {
			name, codings string
			sent          []byte
		}{
			{"a coding the router does not decode", "compress", []byte("\x1f\x9d\x90\x7b\x00")},
			{"br cut short", "br", []byte("\x1b\x03\x00\xf8")},
			{"br past the bound", "br", inCodings(t, pastTheBound, "br")},
			{"gzip then br past the bound", "gzip, br", inCodings(t, pastTheBound, "gzip, br")},
		} {
			t.Run(fmt.Sprintf("%s, %s", tc.name, undecodable.name), func(t *testing.T) {
				t.Run("beside a healthy backup", func(t *testing.T) {
					coded := readNodeAnswer(t, tc, undecodable.sent, undecodable.codings)
					require.EqualValues(t, 1, coded.primaryAsked, "the primary is asked first")
					require.Equal(t, http.StatusOK, coded.read.status, coded.read.body)
					require.JSONEq(t, tc.healthy, coded.read.body, "the backup's answer")
					require.EqualValues(t, 1, coded.backupAsked, "the backup is asked")
				})
				t.Run("alone", func(t *testing.T) {
					read := aloneRead(t, tc, undecodable.sent, undecodable.codings)
					require.Equal(t, unreadable.status, read.status, read.body)
					require.Equal(t, unreadable.contentType, read.contentType)
					require.Equal(t, unreadable.nodeError, read.nodeError, "router-identified-node-error")
					require.Empty(t, read.header.Values("Content-Encoding"), "the router's own reply")
					require.True(t, json.Valid([]byte(read.body)), "the router's JSON: %q", read.body)
					if tc.iface.name != "graphql" {
						require.Contains(t, read.body, "NO_PROVIDER_ANSWER")
					}
				})
			})
		}
	}
}

// A GraphQL read's 5xx is filed by GraphQL's own rows, and one they read is served as the node's
// reply under that 5xx. One whose body the router cannot decode keeps the verdict but is not served:
// the 5xx fails the relay, and the failed-relay path does not forward a body it cannot read, so the
// client gets the router's NO_PROVIDER_ANSWER, never the node's bytes. In a coding the router decodes
// it is its plain twin.
func TestAGraphQL5xxTheRouterCannotDecodeIsNotServedAsTheNodesReply(t *testing.T) {
	rand.InitRandomSeed()
	var graphql failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.name == "graphql" {
			graphql = iface
		}
	}
	const mistake = `{"data":null,"errors":[{"message":"Unknown field","extensions":{"code":"GRAPHQL_VALIDATION_FAILED"}}]}`
	read := func(t *testing.T, sent []byte, codings string) failedReplyClientRead {
		withFreshRelayHoldoff(t)
		var asked atomic.Int32
		return startFailedReplyRouter(t, graphql, nodeAnswersCoded(t, http.StatusServiceUnavailable, sent, codings, &asked))()
	}
	plain := read(t, []byte(mistake), "")
	require.Equal(t, http.StatusServiceUnavailable, plain.status, "setup: the plain 503 is served as the node's reply: %s", plain.body)
	require.JSONEq(t, mistake, plain.body)

	coded := read(t, inCodings(t, []byte(mistake), "br"), "br")
	require.Equal(t, plain.status, coded.status)
	require.Equal(t, plain.body, coded.body, "the node's answer, decoded")
	require.Empty(t, coded.header.Values("Content-Encoding"))

	for _, undecodable := range []struct {
		name, codings string
		sent          []byte
	}{
		{"a coding the router does not decode", "compress", []byte("\x1f\x9d\x90\x7b\x00")},
		{"br cut short", "br", []byte("\x1b\x03\x00\xf8")},
	} {
		t.Run(undecodable.name, func(t *testing.T) {
			got := read(t, undecodable.sent, undecodable.codings)
			require.Equal(t, http.StatusBadGateway, got.status, got.body)
			require.Empty(t, got.header.Values("Content-Encoding"), "the router's own reply")
			require.True(t, json.Valid([]byte(got.body)), "the router's JSON: %q", got.body)
			require.Contains(t, got.body, "NO_PROVIDER_ANSWER")
		})
	}
}

// A write every copy of which the node refuses under a 400 sent in a content coding ends as its
// plain twin does, on every interface the router reads a write's 400 by its body (Tendermint RPC
// holds a write's 400 at an unknown outcome whatever it says): the client gets the same status, the
// same Router-Write-Outcome and the same body, decoded, without a Content-Encoding.
func TestACodedWriteRefusalIsItsPlainTwin(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, c := range []struct {
		iface failedReplyInterface
		body  string
	}{
		{evmWrite, `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"nonce too low"}}`},
		{restWrite, `{"code":32,"message":"account sequence mismatch, expected 7, got 6: incorrect account sequence","details":[]}`},
	} {
		t.Run(c.iface.name, func(t *testing.T) {
			read := func(t *testing.T, codings string) failedReplyClientRead {
				withFreshRelayHoldoff(t)
				var a, b atomic.Int32
				sent := inCodings(t, []byte(c.body), codings)
				return startFailedReplyRouter(t, c.iface,
					nodeAnswersCoded(t, http.StatusBadRequest, sent, codings, &a), nodeAnswersCoded(t, http.StatusBadRequest, sent, codings, &b))()
			}
			plain := read(t, "")
			require.NotEqual(t, writeOutcomeUnknown, plain.header.Get(common.WRITE_OUTCOME_HEADER_NAME),
				"setup: the plain refusal is not an unknown outcome: %s", plain.body)
			for _, codings := range []string{"br", "zstd", "deflate", "gzip, br"} {
				t.Run(codings, func(t *testing.T) {
					coded := read(t, codings)
					require.Equal(t, plain.status, coded.status, coded.body)
					require.Equal(t, plain.header.Get(common.WRITE_OUTCOME_HEADER_NAME), coded.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
					require.Equal(t, plain.nodeError, coded.nodeError, "router-identified-node-error")
					require.Empty(t, coded.header.Values("Content-Encoding"), "the reply names no coding")
					requireSameReplyBody(t, plain, coded)
				})
			}
		})
	}
}

// A write every copy of which the node answers under a 400 the router cannot decode has no answer the
// router can read, so the copy may have run: the client gets the router's unknown outcome, with
// Router-Write-Outcome: unknown, on every interface, never a refusal read from bytes it could not
// read, and never those bytes.
func TestAWriteAnswerTheRouterCannotDecodeIsAnUnknownOutcome(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	graphQLWrite := failedReplyInterface{
		name: "graphql", chainID: "SUI", apiInterface: spectypes.APIInterfaceGraphQL, parser: suiGraphQLWriteParser,
		method: http.MethodPost, path: "/", graphQLShape: true,
		body: `{"query":"mutation { executeTransaction(transactionDataBcs: \"x\", signatures: [\"y\"]) { digest } }"}`,
	}
	for _, iface := range []failedReplyInterface{evmWrite, tendermintPostWrite, restWrite, graphQLWrite} {
		for _, undecodable := range []struct {
			name, codings string
			sent          []byte
		}{
			{"a coding the router does not decode", "compress", []byte("\x1f\x9d\x90\x7b\x00")},
			{"br cut short", "br", []byte("\x1b\x03\x00\xf8")},
		} {
			t.Run(iface.name+", "+undecodable.name, func(t *testing.T) {
				withFreshRelayHoldoff(t)
				var a, b atomic.Int32
				read := startFailedReplyRouter(t, iface,
					nodeAnswersCoded(t, http.StatusBadRequest, undecodable.sent, undecodable.codings, &a),
					nodeAnswersCoded(t, http.StatusBadRequest, undecodable.sent, undecodable.codings, &b))()
				require.NotZero(t, a.Load()+b.Load())
				require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "%d %s", read.status, read.body)
				require.Empty(t, read.header.Values("Content-Encoding"), "the router's own reply")
				require.True(t, json.Valid([]byte(read.body)), "the router's JSON: %q", read.body)
			})
		}
	}
}

// CometBFT answers a Tendermint GET that fails with a 500 and its JSON-RPC error, and that 500 is the
// node's reply, read by its body (uriServerErrorIsNodeReply). In a content coding it is its plain
// twin: the same status, the same verdict, and the node's body, decoded, without a Content-Encoding.
func TestATendermintGET500InACodingIsItsPlainTwin(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	var get failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceTendermintRPC {
			get = iface
		}
	}
	require.NotEmpty(t, get.name)
	get.method, get.path, get.body = http.MethodGet, "/block?height=abc", ""
	read := func(t *testing.T, codings string) (failedReplyClientRead, int32) {
		withFreshRelayHoldoff(t)
		var a, b atomic.Int32
		sent := inCodings(t, []byte(cometBFTNotANumber), codings)
		read := startFailedReplyRouter(t, get,
			nodeAnswersCoded(t, http.StatusInternalServerError, sent, codings, &a),
			nodeAnswersCoded(t, http.StatusInternalServerError, sent, codings, &b))()
		return read, a.Load() + b.Load()
	}
	plain, plainAsked := read(t, "")
	require.Equal(t, http.StatusInternalServerError, plain.status, "setup: the plain 500 is the node's reply: %s", plain.body)
	require.JSONEq(t, cometBFTNotANumber, plain.body)
	require.Equal(t, "true", plain.nodeError)
	for _, codings := range []string{"br", "zstd", "deflate", "gzip", "gzip, br"} {
		t.Run(codings, func(t *testing.T) {
			coded, asked := read(t, codings)
			require.Equal(t, plain.status, coded.status, coded.body)
			require.Equal(t, plain.body, coded.body, "the node's answer, decoded")
			require.Equal(t, plain.nodeError, coded.nodeError, "router-identified-node-error")
			require.Equal(t, plainAsked, asked, "the caller's mistake is asked of as many nodes as its plain twin")
			require.Empty(t, coded.header.Values("Content-Encoding"), "the reply names no coding")
		})
	}
}

// requireSameReplyBody asserts that coded's body is plain's: the node's answer as is, or the router's
// own reply, whose guid differs from one request to the next.
func requireSameReplyBody(t *testing.T, plain, coded failedReplyClientRead) {
	t.Helper()
	if plain.guid != "" && strings.Contains(plain.body, plain.guid) {
		require.Equal(t, strings.ReplaceAll(plain.body, plain.guid, "<guid>"), strings.ReplaceAll(coded.body, coded.guid, "<guid>"))
		return
	}
	require.Equal(t, plain.body, coded.body)
}

// cosmos500NodesIn is cosmos500Nodes whose two nodes answer body under the Content-Encoding codings.
func cosmos500NodesIn(t *testing.T, body, codings string) (*RPCSmartRouterServer, *scoringSpyOptimizer, *atomic.Int64) {
	t.Helper()
	spy := &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
	}
	hits := &atomic.Int64{}
	sent := inCodings(t, []byte(body), codings)
	counted := func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", codings)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write(sent)
	}
	server, urls := newRelayEndServerScoredBy(t, spy, "COSMOSHUB", spectypes.APIInterfaceRest,
		relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
		[]relayEndNode{{name: "cosmos-a", handler: counted}, {name: "cosmos-b", handler: counted}}, nil)
	for _, url := range urls {
		tipAt := endpointtip.Key("COSMOSHUB", spectypes.APIInterfaceRest, url)
		endpointtip.Default().Set(tipAt, endpointtip.Tip{Block: 26_500_000, ObservedAt: time.Now(), Source: endpointtip.SourcePoll}, time.Minute)
		t.Cleanup(func() { endpointtip.Default().Remove(tipAt) })
	}
	return server, spy, hits
}

// A broadcast whose every copy answers the Cosmos gateway's decode refusal, a 500, in br, zstd or
// deflate is its plain twin (TestCosmosRESTDecodeRefusal_ABroadcastBlamesNoEndpointAndStaysUnknown):
// each copy is filed as the chain refusing the transaction, no node gets a failure sample, and the
// write is held at the router's OUTCOME_UNKNOWN with Router-Write-Outcome: unknown.
func TestCosmosRESTDecodeRefusal_ACodedBroadcastIsItsPlainTwin(t *testing.T) {
	rand.InitRandomSeed()
	for i, codings := range []string{"br", "zstd", "deflate", "gzip, br"} {
		t.Run(codings, func(t *testing.T) {
			guid := uint64(9_301_400 + i)
			server, spy, hits := cosmos500NodesIn(t, cosmosGatewayDecodeRefusal, codings)
			read := captureRelayEnds(t)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
			defer cancel()
			result, _ := server.SendRelay(ctx, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"AAAA","mode":"BROADCAST_MODE_SYNC"}`, http.MethodPost, relayEndNoCustomerID, "", nil, nil)

			require.NotNil(t, result)
			requireUnknownWriteResult(t, result)
			require.EqualValues(t, 2, hits.Load(), "the write went to every node, once")
			require.Zero(t, spy.failures.Load(), "the nodes refused the bytes: no failure sample")
			_, attempts := relayEndAttemptCodes(t, read, guid)
			require.Equal(t, []relayEndAttemptCode{{ErrorCode: "CHAIN_TX_REJECTED"}, {ErrorCode: "CHAIN_TX_REJECTED"}}, attempts)
		})
	}
}
