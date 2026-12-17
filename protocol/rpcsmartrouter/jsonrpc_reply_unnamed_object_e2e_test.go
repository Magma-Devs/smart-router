package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279, Part I §1 on one reply object under id null or with no id member. It names no id the
// router assigned, so it is C5: "a JSON-RPC reply whose id differs, compared as text, from the id the
// router assigned". The one exception in §1's own words: "a reply with id: null and a well-formed error
// is read by its code (§1 step 2)". Two kinds of request are not held to a reply id: a Tendermint URI
// request ("carry no id, so the check does not apply"), and one to node software that sends no reply id
// at all, the XRP Ledger's (rippled, Clio), which is read as before.

// unnamedReplyNode answers every request with body, its ids as written (keepIDsHeader): a node that
// answers under null or with no id. hits counts the requests it got.
func unnamedReplyNode(name, body string, hits *atomic.Int32) relayEndNode {
	return relayEndNode{name, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(keepIDsHeader, "true")
		_, _ = w.Write([]byte(body))
	}}
}

// countingNode is an upstream that answers every request with status 200 and body as written, no id
// echoed, and counts the requests it got.
func countingNode(t *testing.T, body string, hits *atomic.Int32) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// A read a provider answered with one object under id null without a well-formed error, or with no id
// member, is that provider's fault (C5): its endpoint is struck, relay_end files the attempt under
// NODE_MALFORMED_REPLY, and the read is asked of another provider, whose answer the client gets under
// its own id. Before, the node's object was the read's answer: a result under null or no id was served,
// and an error with no id was read by its code (here a -32602, the caller's, never asked again).
func TestUpstreamID_AReadAnsweredUnderNullOrNoIDIsAskedOfAnotherProvider(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	eth := ethJsonRPCParser(t)
	for i, tc := range []struct{ name, reply string }{
		{"a result under null", `{"jsonrpc":"2.0","id":null,"result":"0xbad"}`},
		{"a result with no id", `{"jsonrpc":"2.0","result":"0xbad"}`},
		{"an error with no id", `{"jsonrpc":"2.0","error":{"code":-32602,"message":"invalid params"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			good := newRecordingUpstream(t, recordedAnswer)
			server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				[]relayEndNode{unnamedReplyNode("unnamed", tc.reply, &hits)},
				[]relayEndNode{{"good", func(w http.ResponseWriter, r *http.Request) { proxyTo(w, r, good.url) }}})
			relayEnds := captureRelayEnds(t)
			guid := uint64(7540 + i)
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", `{"jsonrpc":"2.0","id":"c","method":"eth_chainId","params":[]}`)
			require.NoError(t, err)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"c","result":"0x1"}`, string(result.Reply.Data), "the peer's answer, under the caller's id")
			require.Equal(t, "good", result.ProviderInfo.ProviderAddress)
			require.Equal(t, int32(1), hits.Load(), "the provider at fault was asked once")
			require.NotEmpty(t, good.postsOf(), "the read was asked of the peer")
			for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
				if endpoint.ProviderAddress == "unnamed" {
					require.Equal(t, uint64(1), endpoint.Endpoint.ConnectionRefusals, "the provider's endpoint is struck")
				}
			}
			require.Equal(t, common.RouterErrorNodeMalformedReply.Name, relayEndEventAttemptErrorCode(t, relayEndOfGUID(t, relayEnds, guid), "unnamed"),
				"relay_end files the attempt under C5's code")
		})
	}
}

// A read's well-formed error under id null "is read by its code (§1 step 2)": exactly as the same error
// under the router's own id is. The same provider serves it, the peer is asked or not alike, the
// endpoint is struck or not alike, and relay_end files the same code, never C5's.
func TestUpstreamID_AReadsErrorUnderNullIsReadByItsCodeAsUnderItsOwnID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	eth := ethJsonRPCParser(t)
	const errorObject = `{"code":-32602,"message":"invalid params"}`
	type reading struct {
		from, code, errorObject string
		peerAsked               bool
		strikes                 uint64
	}
	read := func(t *testing.T, guid uint64, node relayEndNode) reading {
		t.Helper()
		good := newRecordingUpstream(t, recordedAnswer)
		server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
			[]relayEndNode{node},
			[]relayEndNode{{"good", func(w http.ResponseWriter, r *http.Request) { proxyTo(w, r, good.url) }}})
		relayEnds := captureRelayEnds(t)
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", `{"jsonrpc":"2.0","id":"c","method":"eth_chainId","params":[]}`)
		require.NoError(t, err)
		got := reading{
			from:        result.ProviderInfo.ProviderAddress,
			code:        relayEndEventAttemptErrorCode(t, relayEndOfGUID(t, relayEnds, guid), node.name),
			errorObject: gjson.GetBytes(result.Reply.Data, "error").Raw,
			peerAsked:   len(good.postsOf()) > 0,
		}
		for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
			if endpoint.ProviderAddress == node.name {
				got.strikes = endpoint.Endpoint.ConnectionRefusals
			}
		}
		return got
	}
	var hits atomic.Int32
	underNull := read(t, 7550, unnamedReplyNode("node", `{"jsonrpc":"2.0","id":null,"error":`+errorObject+`}`, &hits))
	// The id-echoing upstream puts the router's id on the error, as a node answering it would.
	underItsID := read(t, 7551, relayEndNode{"node", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":` + errorObject + `}`))
	}})
	require.NotEqual(t, common.RouterErrorNodeMalformedReply.Name, underNull.code, "read by its code, not C5")
	require.Equal(t, underItsID, underNull)
	require.JSONEq(t, errorObject, underNull.errorObject, "the client gets the node's error")
}

// A write's copy answered with one object under id null without a well-formed error, or with no id
// member, may have run, and its reply cannot be read for the outcome: the copy fails as C5
// (NODE_MALFORMED_REPLY), never sent again, and with no copy that took the write the client gets the
// router's OUTCOME_UNKNOWN reply with the hash, relay_end write_unknown. Before, the node's object was
// the write's answer: a result under null or no id accepted it, "already known" with no id accepted it,
// and "insufficient funds" with no id rejected it.
func TestJSONRPCWrite_ACopyAnsweredUnderNullOrNoIDMayHaveRun(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	for _, tc := range []struct{ name, reply string }{
		{"its hash under null", `{"jsonrpc":"2.0","id":null,"result":"` + hash + `"}`},
		{"its hash with no id", `{"jsonrpc":"2.0","result":"` + hash + `"}`},
		{"already known with no id", `{"jsonrpc":"2.0","error":{"code":-32000,"message":"already known"}}`},
		{"insufficient funds with no id", `{"jsonrpc":"2.0","error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, evmWrite, writeVerdictUpstream(t, http.StatusOK, tc.reply), writeVerdictUpstream(t, http.StatusOK, tc.reply))()
			requireUnknownWrite(t, read, `77`, hash)
			event := relayEndOfRead(t, relayEnds, read)
			require.Equal(t, "write_unknown", event.Outcome)
			require.Len(t, event.Attempts, 2, "one copy to each provider, never sent again")
			for _, attempt := range event.Attempts {
				require.Equal(t, common.RouterErrorNodeMalformedReply.Name, attempt.ErrorCode, "each copy is C5")
			}
		})
	}

	t.Run("a copy under the write's own id still takes it", func(t *testing.T) {
		read := startFailedReplyRouter(t, evmWrite,
			writeVerdictUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":null,"result":"`+hash+`"}`),
			writeVerdictUpstreamAfter(t, http.StatusOK, `{"jsonrpc":"2.0","id":{id},"result":"`+hash+`"}`, 50*time.Millisecond))()
		require.Equal(t, http.StatusOK, read.status)
		require.JSONEq(t, `{"jsonrpc":"2.0","id":77,"result":"`+hash+`"}`, read.body, "the copy that took it, under the caller's id")
		require.Equal(t, writeOutcomeAccepted, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	})

	// "a reply with id: null and a well-formed error is read by its code (§1 step 2)": the client
	// gets what the same error under the write's own id gets.
	t.Run("a well-formed error under null is read by its code", func(t *testing.T) {
		const funds = `{"code":-32000,"message":"insufficient funds for gas * price + value"}`
		underNull := startFailedReplyRouter(t, evmWrite,
			writeVerdictUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":null,"error":`+funds+`}`),
			writeVerdictUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":null,"error":`+funds+`}`))()
		underItsID := startFailedReplyRouter(t, evmWrite,
			writeVerdictUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":{id},"error":`+funds+`}`),
			writeVerdictUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":{id},"error":`+funds+`}`))()
		require.Equal(t, underItsID.status, underNull.status)
		require.JSONEq(t, funds, gjson.Get(underNull.body, "error").Raw, "the node's error: %s", underNull.body)
		require.JSONEq(t, gjson.Get(underItsID.body, "error").Raw, gjson.Get(underNull.body, "error").Raw)
		require.Equal(t, underItsID.header.Get(common.WRITE_OUTCOME_HEADER_NAME), underNull.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		require.Equal(t, underItsID.nodeError, underNull.nodeError)
	})
}

// The XRP Ledger's node software answers with no reply id: rippled and Clio send {"result": {...}}
// with no "jsonrpc" and no "id" member, whatever id the request carries. The router does not hold it to
// one (repliesCarryNoID): a read is served from the first node, never asked again, and a submit is read
// by its engine result, as before. The same reply on a chain of another family is C5.
func TestUpstreamID_TheXRPLedgersNodeSoftwareIsNotHeldToAReplyID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx := context.Background()
	const (
		accountInfo    = `{"jsonrpc":"2.0","id":7,"method":"account_info","params":[{"account":"rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh"}]}`
		accountReply   = `{"result":{"account_data":{"Account":"rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh","Balance":"1000"},"status":"success","validated":true}}`
		submitWithAnID = `{"jsonrpc":"2.0","id":7,"method":"submit","params":[{"tx_blob":"1200002280000000"}]}`
	)

	t.Run("a read", func(t *testing.T) {
		var hits atomic.Int32
		address := startXRPLRouter(t, ctx, map[string]string{"first": countingNode(t, accountReply, &hits), "second": countingNode(t, accountReply, &hits)})
		response, body := postToRouter(t, ctx, address, accountInfo)
		require.Equal(t, http.StatusOK, response.StatusCode, string(body))
		require.JSONEq(t, accountReply, string(body), "the node's reply, as it sent it")
		require.Equal(t, int32(1), hits.Load(), "served from the first node, never asked again")
	})

	t.Run("a submit", func(t *testing.T) {
		var hits atomic.Int32
		address := startXRPLRouter(t, ctx, map[string]string{"first": countingNode(t, xrplApplied, &hits), "second": countingNode(t, xrplApplied, &hits)})
		response, body := postToRouter(t, ctx, address, submitWithAnID)
		require.Equal(t, http.StatusOK, response.StatusCode, string(body))
		require.Equal(t, engineVerdictOf(t, []byte(xrplApplied)), engineVerdictOf(t, body), string(body))
		require.NotContains(t, string(body), chainlib.RouterReplyOutcomeUnknown.Name, "not the router's unknown reply")
	})

	t.Run("the sender", func(t *testing.T) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(xrplApplied))
		}))
		t.Cleanup(upstream.Close)
		directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		t.Cleanup(func() { directConn.Close() })
		chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		chainParser.SetSpec(fixture.CreateMockXRPLSpec("XRPT"))
		submit := func(t *testing.T) chainlib.ChainMessage {
			t.Helper()
			message, err := chainParser.ParseMsg("", []byte(submitWithAnID), http.MethodPost, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			return message
		}

		xrpl := &DirectRPCRelaySender{directConnection: directConn, endpointName: "rippled", chainID: "XRPT", chainFamily: common.ChainFamilyXRP}
		result, err := xrpl.SendDirectRelay(ctx, submit(t), 5*time.Second)
		require.NoError(t, err)
		require.Equal(t, xrplApplied, string(result.Reply.Data), "the node's reply, as it sent it")
		require.NoError(t, result.UnpairedReply)

		other := &DirectRPCRelaySender{directConnection: directConn, endpointName: "rippled", chainFamily: common.ChainFamilyEVM}
		_, err = other.SendDirectRelay(ctx, submit(t), 5*time.Second)
		require.True(t, errors.Is(err, routersession.ErrReplyIDMismatch), "the same reply where node software echoes the id: %v", err)
	})
}

// Part I §1: "Tendermint URI requests carry no id, so the check does not apply". A client's Tendermint
// GET goes to the node as a GET, with no body and no id (MAG-5267), so its node's reply is not paired,
// whether it carries no id or a result under null: the first node's reply is served. The same reply to
// a Tendermint JSON-RPC POST, which carries the router's id, is C5, and the request is asked of the
// other node.
func TestUpstreamID_ATendermintGETIsNotHeldToAReplyID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = time.Second
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })
	var tendermint failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceTendermintRPC {
			tendermint = iface
		}
	}
	require.NotEmpty(t, tendermint.name)
	get := tendermint
	get.method, get.path, get.body = http.MethodGet, "/status", ""

	for _, reply := range []string{
		`{"jsonrpc":"2.0","result":{"node_info":{"network":"cosmoshub-4"}}}`,
		`{"jsonrpc":"2.0","id":null,"result":{"node_info":{"network":"cosmoshub-4"}}}`,
	} {
		t.Run(reply, func(t *testing.T) {
			var getHits atomic.Int32
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, get, countingNode(t, reply, &getHits), countingNode(t, reply, &getHits))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, reply, read.body, "the node's reply, as it sent it")
			require.Equal(t, int32(1), getHits.Load(), "a GET is served from the first node")
			require.Equal(t, "ok", relayEndOfRead(t, relayEnds, read).Outcome)

			var postHits atomic.Int32
			read = startFailedReplyRouter(t, tendermint, countingNode(t, reply, &postHits), countingNode(t, reply, &postHits))()
			require.Equal(t, int32(2), postHits.Load(), "a POST so answered is asked of the other node")
			for _, attempt := range relayEndOfRead(t, relayEnds, read).Attempts {
				require.Equal(t, common.RouterErrorNodeMalformedReply.Name, attempt.ErrorCode, "each POST attempt is C5")
			}
		})
	}
}

// batchRefusal is one well-formed JSON-RPC error object a node answers a whole batch with, its id
// member written as idMember ("" for none).
func batchRefusal(idMember string) string {
	return `{"jsonrpc":"2.0",` + idMember + `"error":{"code":-32600,"message":"batch not supported"}}`
}

// One well-formed error object answering a batch of reads is read by its code, whatever its id (Part I
// R-O: "A batch answered with a single well-formed JSON-RPC error object is one reply classified by its
// code under §1 step 2 (for a batch the router parsed, -32600 is C3); it is not the short-array case").
// A batch has no one id the router assigned for the object's to differ from, so §1's id check (C5) does
// not reach it: with no id, under one of the router's ids or under another id, the object reads exactly
// as it does under null, the id §1 itself reads by code. Never NODE_MALFORMED_REPLY, never a strike.
// What the code reads as is the rows' (a node's -32600 is the C3 refusal, NODE_REFUSED_REQUEST, since
// ticket 5248's PR), so the test pins the reading to the null-id one, not to a code.
func TestUpstreamID_OneErrorObjectAnsweringABatchOfReadsIsReadByItsCode(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	eth := ethJsonRPCParser(t)
	const batch = `[{"jsonrpc":"2.0","id":"a","method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":"b","method":"eth_blockNumber","params":[]}]`
	type reading struct {
		code, outcome, stopReason, errorObject string
		nodeAsked, peerAsked                   int
		strikes                                uint64
	}
	read := func(t *testing.T, guid uint64, idMember func(sent []byte) string) (reading, string) {
		t.Helper()
		var hits atomic.Int32
		node := relayEndNode{"node", func(w http.ResponseWriter, r *http.Request) {
			sent, _ := io.ReadAll(r.Body)
			hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(keepIDsHeader, "true")
			_, _ = w.Write([]byte(batchRefusal(idMember(sent))))
		}}
		good := newRecordingUpstream(t, recordedAnswer)
		server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
			[]relayEndNode{node},
			[]relayEndNode{{"good", func(w http.ResponseWriter, r *http.Request) { proxyTo(w, r, good.url) }}})
		relayEnds := captureRelayEnds(t)
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", batch)
		require.NoError(t, err)
		event := relayEndOfGUID(t, relayEnds, guid)
		got := reading{
			code:        relayEndEventAttemptErrorCode(t, event, "node"),
			errorObject: gjson.GetBytes(result.Reply.Data, "error").Raw,
			nodeAsked:   int(hits.Load()),
			peerAsked:   len(good.postsOf()),
		}
		got.outcome, _ = event["outcome"].(string)
		got.stopReason, _ = event["stop_reason"].(string)
		for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
			if endpoint.ProviderAddress == "node" {
				got.strikes = endpoint.Endpoint.ConnectionRefusals
			}
		}
		return got, string(result.Reply.Data)
	}

	underNull, _ := read(t, 7560, func([]byte) string { return `"id":null,` })
	require.NotEqual(t, common.RouterErrorNodeMalformedReply.Name, underNull.code, "§1 reads a well-formed error under null by its code")
	require.Zero(t, underNull.strikes)
	for i, tc := range []struct {
		name     string
		idMember func(sent []byte) string
		// reply is the client's reply.
		reply string
	}{
		{"with no id", func([]byte) string { return `` }, batchRefusal(``)},
		{"under the first request's router id", func(sent []byte) string { return `"id":` + gjson.GetBytes(sent, "0.id").Raw + `,` }, batchRefusal(`"id":"a",`)},
		{"under an id the router did not send", func([]byte) string { return `"id":424242,` }, batchRefusal(`"id":424242,`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, reply := read(t, uint64(7561+i), tc.idMember)
			require.Equal(t, underNull, got, "read as the same object under null is")
			require.JSONEq(t, tc.reply, reply, "the node's object, never one of the router's ids")
		})
	}
}

// The same object answering a split batch's parts. Its read part is a batch of reads: the object is
// read by its code, whatever its id (R-O, above), and the read gets it under its own id. Its write part
// is a copy of writes, which R-O holds to the single-write rules ("A copy's non-array reply follows the
// single-write rules"), so §1 reads the object as it reads a lone write's reply: with no id it names no
// id the router assigned (C5), the copy may have run, and the write gets OUTCOME_UNKNOWN, relay_end
// write_unknown.
func TestWriteBatchSplit_OneErrorObjectIsReadByItsCodeForTheReadPartAndIsC5ForTheWritePart(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	body := "[" + chainIDRequest + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]"
	split := writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", body)
	readPartCodes := func(t *testing.T, relayEnds func() []string, read failedReplyClientRead) []string {
		t.Helper()
		guid, err := strconv.ParseUint(read.guid, 10, 64)
		require.NoError(t, err)
		var codes []string
		for _, attempt := range gjson.Get(onlyRelayEnd(t, relayEnds(), guid), "attempts").Array() {
			if attempt.Get("part").String() == "read" {
				codes = append(codes, attempt.Get("error_code").String())
			}
		}
		return codes
	}

	t.Run("the read part", func(t *testing.T) {
		// readRefusing answers the read part with the refusal and the write with its hash under the
		// router's id.
		readRefusing := func(t *testing.T, idMember string) string {
			t.Helper()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sent, _ := io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				if strings.Contains(string(sent), "eth_sendRawTransaction") {
					_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":` + gjson.GetBytes(sent, "0.id").Raw + `,"result":"` + evmRawTxHash0 + `"}]`))
					return
				}
				_, _ = w.Write([]byte(batchRefusal(idMember)))
			}))
			t.Cleanup(server.Close)
			return server.URL
		}
		relayEnds := captureRelayEnds(t)
		underNull := startFailedReplyRouter(t, split, readRefusing(t, `"id":null,`), readRefusing(t, `"id":null,`))()
		noID := startFailedReplyRouter(t, split, readRefusing(t, ``), readRefusing(t, ``))()
		for _, read := range []failedReplyClientRead{underNull, noID} {
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 2, read.body)
			require.JSONEq(t, `{"code":-32600,"message":"batch not supported"}`, gjson.GetBytes(objects[0], "error").Raw, "the read gets the node's error")
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":"`+evmRawTxHash0+`"}`, string(objects[1]), "the write keeps its answer")
		}
		nullCodes, noIDCodes := readPartCodes(t, relayEnds, underNull), readPartCodes(t, relayEnds, noID)
		require.NotEmpty(t, noIDCodes)
		require.Equal(t, nullCodes, noIDCodes, "the read part reads the object with no id as under null")
		require.NotContains(t, noIDCodes, common.RouterErrorNodeMalformedReply.Name, "read by its code, not C5")
	})

	t.Run("the write part", func(t *testing.T) {
		relayEnds := captureRelayEnds(t)
		read := startFailedReplyRouter(t, split,
			writeVerdictUpstream(t, http.StatusOK, batchRefusal(``)), writeVerdictUpstream(t, http.StatusOK, batchRefusal(``)))()
		require.Equal(t, http.StatusOK, read.status, read.body)
		objects := batchReplyObjects(t, read)
		require.Len(t, objects, 2, read.body)
		require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]), "the read keeps its answer")
		var write routerWriteReply
		require.NoError(t, json.Unmarshal(objects[1], &write), string(objects[1]))
		require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, write.Error.Code, string(objects[1]))
		require.Equal(t, writeOutcomeUnknown, write.Error.Data["write_outcome"])
		require.Equal(t, "-, "+writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		guid, err := strconv.ParseUint(read.guid, 10, 64)
		require.NoError(t, err)
		event := gjson.Parse(onlyRelayEnd(t, relayEnds(), guid))
		require.Equal(t, relayOutcomeWriteUnknown, event.Get("outcome").String())
		require.Equal(t, common.RouterErrorNodeMalformedReply.Name, event.Get("error_code").String(), "C5's code")
	})
}

// An array answering one request whose element is under id null or has no id member is "not the
// protocol's shape" (Part I §1: "an element whose id matches no request element, included: C5 at
// once"), so a write's copy so answered may have run (Part I R-L, "When R-L applies": "may have run
// (... a 2xx not in the protocol's shape)"), and a read is asked of another provider. Before, such an
// element stood for the request: a write answered with its hash under null in an array was forwarded
// with no outcome.
func TestUpstreamID_AnArrayElementUnderNullOrNoIDAnsweringOneRequestIsC5(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	for _, tc := range []struct{ name, reply string }{
		{"its hash under null", `[{"jsonrpc":"2.0","id":null,"result":"` + hash + `"}]`},
		{"its hash with no id", `[{"jsonrpc":"2.0","result":"` + hash + `"}]`},
		{"already known under null", `[{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"already known"}}]`},
	} {
		t.Run("a write: "+tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, evmWrite, writeVerdictUpstream(t, http.StatusOK, tc.reply), writeVerdictUpstream(t, http.StatusOK, tc.reply))()
			requireUnknownWrite(t, read, `77`, hash)
			event := relayEndOfRead(t, relayEnds, read)
			require.Equal(t, "write_unknown", event.Outcome)
			require.Len(t, event.Attempts, 2, "one copy to each provider, never sent again")
			for _, attempt := range event.Attempts {
				require.Equal(t, common.RouterErrorNodeMalformedReply.Name, attempt.ErrorCode, "each copy is C5")
			}
		})
	}

	eth := ethJsonRPCParser(t)
	for i, reply := range []string{`[{"jsonrpc":"2.0","id":null,"result":"0xbad"}]`, `[{"jsonrpc":"2.0","result":"0xbad"}]`} {
		t.Run("a read: "+reply, func(t *testing.T) {
			var hits atomic.Int32
			good := newRecordingUpstream(t, recordedAnswer)
			server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				[]relayEndNode{unnamedReplyNode("unnamed", reply, &hits)},
				[]relayEndNode{{"good", func(w http.ResponseWriter, r *http.Request) { proxyTo(w, r, good.url) }}})
			relayEnds := captureRelayEnds(t)
			guid := uint64(7570 + i)
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", `{"jsonrpc":"2.0","id":"c","method":"eth_chainId","params":[]}`)
			require.NoError(t, err)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"c","result":"0x1"}`, string(result.Reply.Data), "the peer's answer, under the caller's id")
			require.Equal(t, int32(1), hits.Load(), "the provider at fault was asked once")
			require.Equal(t, common.RouterErrorNodeMalformedReply.Name, relayEndEventAttemptErrorCode(t, relayEndOfGUID(t, relayEnds, guid), "unnamed"))
		})
	}
}
