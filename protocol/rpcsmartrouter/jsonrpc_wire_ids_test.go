package rpcsmartrouter

import (
	"encoding/json"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// sentIDs are the ids the router put on body, in order, one per member of a batch: "" for a request
// that has none.
func sentIDs(t *testing.T, body []byte) []string {
	t.Helper()
	parsed := gjson.ParseBytes(body)
	if !parsed.IsArray() {
		return []string{parsed.Get("id").Raw}
	}
	var ids []string
	for _, member := range parsed.Array() {
		ids = append(ids, member.Get("id").Raw)
	}
	return ids
}

// The router sends each request under an id it assigns, and changes nothing else: a notification
// keeps having no id, every other byte goes as the caller sent it, and the ids of one batch are
// distinct even when the caller's are not.
func TestWithWireIDs_OnlyTheIDsChange(t *testing.T) {
	t.Run("a single request", func(t *testing.T) {
		body := []byte(` {"jsonrpc":"2.0", "id" : "caller-1","method":"eth_chainId","params":[]}` + "\n")
		request := withWireIDs(body)
		ids := sentIDs(t, request.body)
		require.Len(t, ids, 1)
		wire, err := strconv.ParseUint(ids[0], 10, 64)
		require.NoError(t, err, "the router's id is a plain integer: %s", request.body)
		require.LessOrEqual(t, wire, uint64(maxWireID))
		require.Equal(t, strings.Replace(string(body), `"caller-1"`, ids[0], 1), string(request.body), "only the id changed")
		require.Equal(t, 1, request.ids)
	})
	t.Run("a notification gets no id", func(t *testing.T) {
		body := []byte(`{"jsonrpc":"2.0","method":"eth_chainId","params":[]}`)
		request := withWireIDs(body)
		require.Equal(t, string(body), string(request.body))
		require.Zero(t, request.ids)
	})
	t.Run("a batch, with a repeated id, a null id and a notification", func(t *testing.T) {
		body := []byte(`[{"jsonrpc":"2.0","id":7,"method":"a"}, {"jsonrpc":"2.0","id":7,"method":"b"},{"jsonrpc":"2.0","method":"c"},{"jsonrpc":"2.0","id":null,"method":"d"},{"id":123456789012345678901234567890,"method":"e"}]`)
		request := withWireIDs(body)
		ids := sentIDs(t, request.body)
		require.Len(t, ids, 5)
		require.Empty(t, ids[2], "the notification keeps having no id")
		seen := map[string]bool{}
		for i, id := range ids {
			if i == 2 {
				continue
			}
			require.False(t, seen[id], "the ids of one batch are distinct: %s", request.body)
			seen[id] = true
		}
		require.Equal(t, 4, request.ids)
		require.Equal(t, `null`, string(request.elements[3].caller))
		require.Equal(t, `123456789012345678901234567890`, string(request.elements[4].caller))
		require.True(t, json.Valid(request.body))
	})
	t.Run("a body that is neither an object nor an array goes as it is", func(t *testing.T) {
		for _, body := range []string{``, `   `, `"x"`, `12`} {
			request := withWireIDs([]byte(body))
			require.Equal(t, body, string(request.body))
			require.Zero(t, request.ids)
		}
	})
}

// replyTo is a reply to the request the router sent under id wire.
func replyTo(wire string) string {
	return `{"jsonrpc":"2.0","id":` + wire + `,"result":"0x1"}`
}

// The caller's id comes back byte for byte, whatever form it takes, and nothing else in the reply
// changes.
func TestRestoreCallerIDs_TheCallersIDComesBackByteForByte(t *testing.T) {
	for _, callerID := range []string{`"abc"`, `1.50`, `123456789012345678901234567890`, `null`, `-0`, `"é"`} {
		t.Run(callerID, func(t *testing.T) {
			request := withWireIDs([]byte(`{"jsonrpc":"2.0","id":` + callerID + `,"method":"eth_chainId"}`))
			wire := request.elements[0].wire
			reply, err := request.restoreCallerIDs([]byte("  "+replyTo(wire)+"\n"), true)
			require.NoError(t, err)
			require.Equal(t, "  "+replyTo(callerID)+"\n", string(reply))
		})
	}
	t.Run("a number echoed as a string", func(t *testing.T) {
		request := withWireIDs([]byte(`{"id":"c","method":"m"}`))
		wire := request.elements[0].wire
		reply, err := request.restoreCallerIDs([]byte(replyTo(`"`+wire+`"`)), true)
		require.NoError(t, err)
		require.Equal(t, replyTo(`"c"`), string(reply))
	})
	t.Run("a batch answered out of order", func(t *testing.T) {
		request := withWireIDs([]byte(`[{"id":"a","method":"m"},{"method":"n"},{"id":"b","method":"o"},{"id":9,"method":"p"}]`))
		w := func(i int) string { return request.elements[i].wire }
		reply, err := request.restoreCallerIDs([]byte(`[`+replyTo(w(3))+`, `+replyTo(w(0))+`,`+replyTo(w(2))+`]`), true)
		require.NoError(t, err)
		require.Equal(t, `[`+replyTo(`9`)+`, `+replyTo(`"a"`)+`,`+replyTo(`"b"`)+`]`, string(reply), "the node's order and bytes")
	})
	t.Run("a batch that repeats a caller id comes back in the batch's order", func(t *testing.T) {
		// Once "a" is back on both, the elements no longer say which request each answers, so the
		// reply is put in the batch's order; each element is still the node's own.
		request := withWireIDs([]byte(`[{"id":"a","method":"m"},{"method":"n"},{"id":"a","method":"o"},{"id":9,"method":"p"}]`))
		w := func(i int) string { return request.elements[i].wire }
		reply, err := request.restoreCallerIDs([]byte(`[`+replyTo(w(3))+`, {"jsonrpc":"2.0","id":`+w(2)+`,"result":"0x2"},`+replyTo(w(0))+`]`), true)
		require.NoError(t, err)
		require.Equal(t, `[`+replyTo(`"a"`)+`,{"jsonrpc":"2.0","id":"a","result":"0x2"},`+replyTo(`9`)+`]`, string(reply))
	})
	t.Run("a reply with no id from node software that sends none goes as it is", func(t *testing.T) {
		request := withWireIDs([]byte(`{"id":5,"method":"server_info"}`))
		request.noReplyIDs = true
		body := `{"result":{"status":"success"}}`
		reply, err := request.restoreCallerIDs([]byte(body), true)
		require.NoError(t, err)
		require.Equal(t, body, string(reply))
	})
	t.Run("an error under a null id goes as it is", func(t *testing.T) {
		request := withWireIDs([]byte(`{"id":5,"method":"m"}`))
		body := `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`
		reply, err := request.restoreCallerIDs([]byte(body), true)
		require.NoError(t, err)
		require.Equal(t, body, string(reply))
	})
	t.Run("a single object answering a batch goes as it is", func(t *testing.T) {
		request := withWireIDs([]byte(`[{"id":1,"method":"m"},{"id":2,"method":"n"}]`))
		body := `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}`
		reply, err := request.restoreCallerIDs([]byte(body), true)
		require.NoError(t, err)
		require.Equal(t, body, string(reply))
	})
}

// A reply the router cannot pair with what it sent is the provider's fault. It is still the node's
// reply, which the client gets when no other provider answers (Part IV §3.7): every element under one
// of the router's ids gets its caller's id back, a request answered twice included, and an element
// under an id the router did not send keeps it.
func TestRestoreCallerIDs_AReplyThatDoesNotPairIsAMismatch(t *testing.T) {
	single := withWireIDs([]byte(`{"id":"c","method":"m"}`))
	batch := withWireIDs([]byte(`[{"id":1,"method":"m"},{"id":2,"method":"n"},{"method":"o"}]`))
	w := func(i int) string { return batch.elements[i].wire }
	for _, tc := range []struct {
		name        string
		request     *wireRequest
		reply, want string
	}{
		{"a single reply under an id the router did not send", single, replyTo(`"c"`), replyTo(`"c"`)},
		{"a single reply under another number", single, replyTo(`0`), replyTo(`0`)},
		{"a batch element under an id the router did not send", batch, `[` + replyTo(w(0)) + `,` + replyTo(`"x"`) + `]`, `[` + replyTo(`1`) + `,` + replyTo(`"x"`) + `]`},
		{"a request answered twice", batch, `[` + replyTo(w(0)) + `,` + replyTo(w(0)) + `]`, `[` + replyTo(`1`) + `,` + replyTo(`1`) + `]`},
		{"a request left unanswered", batch, `[` + replyTo(w(1)) + `]`, `[` + replyTo(`2`) + `]`},
		{"more replies than requests", batch, `[` + replyTo(w(0)) + `,` + replyTo(w(1)) + `,{"id":null},{"id":null}]`, `[` + replyTo(`1`) + `,` + replyTo(`2`) + `,{"id":null},{"id":null}]`},
		// A notification asks for no reply (JSON-RPC 2.0), and a result under id null names none of the
		// requests: before, a legacy server's answer to the notification was taken as one.
		{"a notification answered under id null", batch, `[` + replyTo(w(0)) + `,` + replyTo(w(1)) + `,{"id":null,"result":null}]`, `[` + replyTo(`1`) + `,` + replyTo(`2`) + `,{"id":null,"result":null}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply, err := tc.request.restoreCallerIDs([]byte(tc.reply), true)
			require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
			require.Equal(t, tc.want, string(reply), "the node's reply, restored where it pairs")
			// Without the check (a reply already read as a failure) nothing is refused.
			reply, err = tc.request.restoreCallerIDs([]byte(tc.reply), false)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(reply))
		})
	}
}

// An array element under id null or with no id member names no request the router sent: "2xx whose
// body is not the protocol's shape (... an element whose id matches no request element, included: C5
// at once ...)" (Part I §1). The one element that stands for a request is §1's own: "a batch element
// answered id: null with -32600 or -32700 matches the element the router forwarded as the caller wrote
// it, not a valid Request object, and is C2". So a request with an id that no element answers is
// answered only by such an element; any other element under null, and every element with no id, is
// C5, a single request answered by an array included. Node software that sends no reply id is held to
// none, as for one object (repliesCarryNoID). The reply goes as the node sent it, restored where it
// pairs.
//
// Before, any element under null or with no id stood for a request no element answered.
func TestRestoreCallerIDs_AnArrayElementUnderNullOrNoIDStandsOnlyForPartIS1sRefusal(t *testing.T) {
	batch := withWireIDs([]byte(`[{"id":"a","method":"m"},{"id":"b","method":"n"}]`))
	single := withWireIDs([]byte(`{"id":"a","method":"m"}`))
	partOfOne := withWireIDs([]byte(`[{"id":"a","method":"m"}]`))
	a := replyTo(batch.elements[0].wire)
	invalidRequest := `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`
	parseError := `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`
	for _, tc := range []struct {
		name    string
		request *wireRequest
		reply   string
		pairs   bool
	}{
		{"a -32600 under null for the other request", batch, `[` + a + `,` + invalidRequest + `]`, true},
		{"a -32700 under null for the other request", batch, `[` + a + `,` + parseError + `]`, true},
		{"a result under null", batch, `[` + a + `,{"jsonrpc":"2.0","id":null,"result":"0x1"}]`, false},
		{"another error under null", batch, `[` + a + `,{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"x"}}]`, false},
		{"a -32600 with no id", batch, `[` + a + `,{"jsonrpc":"2.0","error":{"code":-32600,"message":"invalid request"}}]`, false},
		{"a result with no id", batch, `[` + a + `,{"jsonrpc":"2.0","result":"0x1"}]`, false},
		{"a part of one request answered by a result under null", partOfOne, `[{"jsonrpc":"2.0","id":null,"result":"0x1"}]`, false},
		{"a part of one request answered by a -32600 under null", partOfOne, `[` + invalidRequest + `]`, true},
		{"a single request answered by an array of a result under null", single, `[{"jsonrpc":"2.0","id":null,"result":"0x1"}]`, false},
		{"a single request answered by an array of a -32600 under null", single, `[` + invalidRequest + `]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := strings.ReplaceAll(tc.reply, `"id":`+tc.request.elements[0].wire+`,`, `"id":"a",`)
			reply, err := tc.request.restoreCallerIDs([]byte(tc.reply), true)
			if tc.pairs {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
			}
			require.Equal(t, want, string(reply), "the node's reply, restored where it pairs")
			reply, err = tc.request.restoreCallerIDs([]byte(tc.reply), false)
			require.NoError(t, err, "a reply already read as a failure is not refused")
			require.Equal(t, want, string(reply))

			guarded := *tc.request
			guarded.noReplyIDs = true
			reply, err = guarded.restoreCallerIDs([]byte(tc.reply), true)
			require.NoError(t, err, "node software that sends no reply id is not held to one")
			require.Equal(t, want, string(reply))
		})
	}
	t.Run("more elements than requests are C5 on every chain", func(t *testing.T) {
		guarded := *batch
		guarded.noReplyIDs = true
		_, err := guarded.restoreCallerIDs([]byte(`[`+a+`,`+invalidRequest+`,`+invalidRequest+`]`), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
	})
}

// One reply object under id null or with no id member names no id the router assigned: Part I §1 makes
// it C5 ("a JSON-RPC reply whose id differs, compared as text, from the id the router assigned"),
// unless it is a well-formed error under null, which "is read by its code (§1 step 2)". It goes as the
// node sent it either way: there is no id of the router's on it to put the caller's in place of. A
// chain whose node software sends no reply id is not held to one, as §1 does not hold a Tendermint URI
// request ("carry no id, so the check does not apply").
func TestRestoreCallerIDs_AnObjectUnderNullOrNoIDIsReadAsPartIS1ReadsIt(t *testing.T) {
	const (
		single = `{"jsonrpc":"2.0","id":"c","method":"eth_chainId","params":[]}`
		batch  = `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`
		// part is a split batch's part of one write, sent as a one-element batch (Part I R-O). One object
		// answering it follows the single-write rules ("A copy's non-array reply follows the single-write
		// rules", R-O), so it is held to §1 as a lone write's reply is.
		part = `[{"jsonrpc":"2.0","id":"w","method":"eth_sendRawTransaction","params":["0x01"]}]`
	)
	for _, tc := range []struct {
		name, request, reply string
		pairs                bool
	}{
		{"a result under null", single, `{"jsonrpc":"2.0","id":null,"result":"0x1"}`, false},
		{"a result with no id", single, `{"jsonrpc":"2.0","result":"0x1"}`, false},
		{"an error with no id", single, `{"jsonrpc":"2.0","error":{"code":-32602,"message":"invalid params"}}`, false},
		{"neither result nor error under null", single, `{"jsonrpc":"2.0","id":null}`, false},
		{"an error under null", single, `{"jsonrpc":"2.0","id":null,"error":{"code":-32601,"message":"Method not found"}}`, true},
		{"an error under null whose code is a string", single, `{"jsonrpc":"2.0","id":null,"error":{"code":"-32601","message":"x"}}`, false},
		{"an error under null whose code is not an integer", single, `{"jsonrpc":"2.0","id":null,"error":{"code":-32601.5,"message":"x"}}`, false},
		{"an error under null with no code", single, `{"jsonrpc":"2.0","id":null,"error":{"message":"x"}}`, false},
		{"a string error under null", single, `{"jsonrpc":"2.0","id":null,"error":"rate limited"}`, false},
		{"a batch of reads answered by one result under null", batch, `{"jsonrpc":"2.0","id":null,"result":"0x1"}`, false},
		{"a batch of reads answered by one result with no id", batch, `{"jsonrpc":"2.0","result":"0x1"}`, false},
		// R-O: one well-formed error answering a batch is read by its code (TestRestoreCallerIDs_OneErrorObjectAnsweringABatchOfReadsIsReadByItsCode).
		{"a batch of reads answered by one error with no id", batch, `{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch not supported"}}`, true},
		{"a batch of reads answered by one error under null", batch, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch not supported"}}`, true},
		{"a part of one write answered by its hash under null", part, `{"jsonrpc":"2.0","id":null,"result":"0x5c50"}`, false},
		{"a part of one write answered by its hash with no id", part, `{"jsonrpc":"2.0","result":"0x5c50"}`, false},
		{"a part of one write answered by an already known with no id", part, `{"jsonrpc":"2.0","error":{"code":-32000,"message":"already known"}}`, false},
		{"a part of one write answered by an already known under null", part, `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"already known"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := withWireIDs([]byte(tc.request))
			request.holdsWrite = tc.request == part
			reply, err := request.restoreCallerIDs([]byte(tc.reply), true)
			if tc.pairs {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
			}
			require.Equal(t, tc.reply, string(reply), "the node's reply, as it sent it")

			// Without the check (a reply already read as a failure) nothing is refused.
			_, err = request.restoreCallerIDs([]byte(tc.reply), false)
			require.NoError(t, err)

			// Node software that sends no reply id: the check does not apply.
			request.noReplyIDs = true
			reply, err = request.restoreCallerIDs([]byte(tc.reply), true)
			require.NoError(t, err)
			require.Equal(t, tc.reply, string(reply))
		})
	}
	t.Run("node software that sends no reply id is still held to the id it does send", func(t *testing.T) {
		request := withWireIDs([]byte(single))
		request.noReplyIDs = true
		_, err := request.restoreCallerIDs([]byte(replyTo(`424242`)), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
	})
}

// One well-formed error object answering a batch of reads is read by its code whatever its id (Part I
// R-O: "A batch answered with a single well-formed JSON-RPC error object is one reply classified by its
// code under §1 step 2 (for a batch the router parsed, -32600 is C3); it is not the short-array case"):
// a batch has no one id the router assigned for the object's to differ from. Under one of the router's
// ids it gets that request's caller id back. A batch that holds a write is held to §1 as a lone write
// is ("A copy's non-array reply follows the single-write rules", R-O): only a well-formed error under
// null pairs; one with no id, or under an id the router did not send, is C5, and so is an error under
// one of the router's ids that leaves the batch's other writes unanswered.
func TestRestoreCallerIDs_OneErrorObjectAnsweringABatchOfReadsIsReadByItsCode(t *testing.T) {
	const (
		reads   = `[{"jsonrpc":"2.0","id":"a","method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":"b","method":"eth_blockNumber","params":[]}]`
		writes  = `[{"jsonrpc":"2.0","id":"a","method":"eth_sendRawTransaction","params":["0x01"]},{"jsonrpc":"2.0","id":"b","method":"eth_sendRawTransaction","params":["0x02"]}]`
		refusal = `"error":{"code":-32600,"message":"batch not supported"}`
	)
	for _, tc := range []struct {
		name       string
		holdsWrite bool
		// id is the object's id member, "" for none, "{0}" for the router's id of the first request.
		id    string
		pairs bool
		want  string // the reply as restored; "" when it goes as the node sent it
	}{
		{"reads, no id", false, "", true, ""},
		{"reads, under null", false, `null`, true, ""},
		{"reads, under the first request's router id", false, "{0}", true, `{"jsonrpc":"2.0","id":"a",` + refusal + `}`},
		{"reads, under an id the router did not send", false, `424242`, true, ""},
		{"writes, no id", true, "", false, ""},
		{"writes, under null", true, `null`, true, ""},
		{"writes, under the first request's router id", true, "{0}", false, `{"jsonrpc":"2.0","id":"a",` + refusal + `}`},
		{"writes, under an id the router did not send", true, `424242`, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := reads
			if tc.holdsWrite {
				body = writes
			}
			request := withWireIDs([]byte(body))
			request.holdsWrite = tc.holdsWrite
			id := strings.ReplaceAll(tc.id, "{0}", request.elements[0].wire)
			reply := `{"jsonrpc":"2.0",` + refusal + `}`
			if tc.id != "" {
				reply = `{"jsonrpc":"2.0","id":` + id + `,` + refusal + `}`
			}
			want := tc.want
			if want == "" {
				want = reply
			}
			restored, err := request.restoreCallerIDs([]byte(reply), true)
			if tc.pairs {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
			}
			require.Equal(t, want, string(restored), "never one of the router's ids")
		})
	}
	t.Run("a result answering a batch of reads is not an error object", func(t *testing.T) {
		request := withWireIDs([]byte(reads))
		_, err := request.restoreCallerIDs([]byte(`{"jsonrpc":"2.0","result":"0x1"}`), true)
		require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
	})
}

// Only the XRP Ledger's node software, rippled and Clio, answers with no reply id; every other family
// that serves JSON-RPC echoes the request's (familiesWithoutReplyIDs). A testnet is XRP through its
// import, as the router's loaded catalog registers it.
func TestRepliesCarryNoID_OnlyTheXRPLedgersNodeSoftware(t *testing.T) {
	require.Equal(t, map[common.ChainFamily]bool{common.ChainFamilyXRP: true}, familiesWithoutReplyIDs,
		"a family is added only with evidence that its node software sends no reply id")
	require.True(t, repliesCarryNoID(common.FamilyScope(common.ChainFamilyXRP)))
	for _, family := range []common.ChainFamily{
		common.ChainFamilyUnknown, common.ChainFamilyEVM, common.ChainFamilyBitcoin, common.ChainFamilyTron,
		common.ChainFamilySolana, common.ChainFamilyNEAR, common.ChainFamilyStellar, common.ChainFamilyCosmosSDK,
	} {
		require.False(t, repliesCarryNoID(common.FamilyScope(family)), family)
	}
	fixture.CreateMockXRPLSpec("XRPT")
	require.True(t, repliesCarryNoID(common.ChainScopeOf("XRPT")))
	require.False(t, repliesCarryNoID(common.ChainScopeOf("ETH1")))
}

// A request whose id a node may read differently from the router (a second "id", or a member whose
// name differs from "id" only in case) gets no router id, and neither does the rest of its batch: the
// body goes as the caller sent it, and its reply is not paired.
func TestWithWireIDs_AnAmbiguousIDLeavesTheRequestAsSent(t *testing.T) {
	for _, body := range []string{
		`{"jsonrpc":"2.0","id":1,"ID":2,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId","id":2}`,
		`{"jsonrpc":"2.0","Id":5,"method":"eth_chainId"}`,
		`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","iD":2,"method":"b"}]`,
		`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","method":"b","ID":3}]`,
	} {
		t.Run(body, func(t *testing.T) {
			request := withWireIDs([]byte(body))
			require.Equal(t, body, string(request.body), "the request goes as the caller sent it")
			require.Zero(t, request.ids)
			reply := []byte(`[{"jsonrpc":"2.0","id":99,"result":"0x1"}]`)
			restored, err := request.restoreCallerIDs(reply, true)
			require.NoError(t, err, "its reply is not paired")
			require.Equal(t, string(reply), string(restored))
		})
	}
	t.Run("an escaped id is the id", func(t *testing.T) {
		body := []byte(`{"jsonrpc":"2.0","\u0069d":"c","method":"eth_chainId"}`)
		request := withWireIDs(body)
		require.Equal(t, 1, request.ids, "a name that unescapes to id is the one id: %s", request.body)
		require.NotContains(t, string(request.body), `"c"`, "and it is replaced")
	})
}

// go-ethereum answers a batch over its limit with an array of one error object, -32600 "batch too
// large", under the first call's id (rpc/handler.go, respondWithBatchTooLarge). Part I §1's bare-status
// table makes that C5 at once: "a batch reply array with fewer or more elements than the request" is a
// 2xx body not in the protocol's shape (the batch-shape rule, Q142, confirmed 2 Nov). So on a batch of
// reads it is a reply the router cannot pair, under the first id or under null alike. A router read
// limit (Part IV J5) at or below the providers' own keeps such a batch from reaching them. A batch that
// holds a write reads it as the node's refusal of the whole batch instead, as main does (MAG-5279,
// review item 957-2; TestRestoreCallerIDs_AWriteBatchRefusedWholeByOneErrorElementPairs).
func TestRestoreCallerIDs_ANodesBatchTooLargeIsTheBatchShapeRulesC5(t *testing.T) {
	body := []byte(`[{"jsonrpc":"2.0","id":"a","method":"x"},{"jsonrpc":"2.0","id":"b","method":"y"}]`)
	for _, under := range []string{"the first id", "null"} {
		t.Run(under, func(t *testing.T) {
			request := withWireIDs(body)
			id := `null`
			if under == "the first id" {
				id = sentIDs(t, request.body)[0]
			}
			reply := `[{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32600,"message":"batch too large"}}]`
			_, err := request.restoreCallerIDs([]byte(reply), true)
			require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
		})
	}
}

// A node's 2xx answer to a one-element batch is read as the answer to its one request: the array's
// one element, the node's own bytes; an empty array is the empty answer to a notification; anything
// else comes back as it is. The reply is not copied: it may be megabytes. It is valid JSON: the sender
// fails a 2xx that is not before the unwrap.
func TestAnswerOfOneElementBatch_TheArraysOneElementIsTheAnswer(t *testing.T) {
	for _, tc := range []struct{ reply, want string }{
		{` [ {"id":1,"result":"0x1"} ] `, `{"id":1,"result":"0x1"}`},
		{`[{"a":[1,2],"id":"x"}]`, `{"a":[1,2],"id":"x"}`},
		{`[]`, ``},
		{` [ ] `, ``},
		{`[{"id":1},{"id":2}]`, `[{"id":1},{"id":2}]`},
		{`{"id":1,"result":"0x1"}`, `{"id":1,"result":"0x1"}`},
		{``, ``},
	} {
		require.Equal(t, tc.want, string(answerOfOneElementBatch([]byte(tc.reply))), "reply %q", tc.reply)
	}
	reply := []byte(`[{"id":1,"result":"0x1"}]`)
	answer := answerOfOneElementBatch(reply)
	require.Equal(t, &reply[1], &answer[0], "the answer is the reply's own bytes, not a copy")
	require.Zero(t, testing.AllocsPerRun(20, func() { _ = answerOfOneElementBatch(reply) }), "the reply is read without a copy")
}

// replyAnswers reads which request each object of a reply answers on the router's own ids, before the
// caller's go back on: an object under no id, null, an id the router did not send or one already
// answered answers none (-1). A reply that pairs whole with a batch that repeats a caller id is read in
// the batch's order, as restoreCallerIDs puts it.
func TestReplyAnswers_EachObjectIsReadOnTheRoutersIDs(t *testing.T) {
	ids := func(wire *wireRequest) []string {
		var out []string
		for _, element := range wire.elements {
			out = append(out, element.wire)
		}
		return out
	}
	batch := withWireIDs([]byte(`[{"id":null,"method":"a"},{"id":"b","method":"b"}]`))
	w := ids(batch)
	for _, tc := range []struct {
		name, reply string
		want        []int
	}{
		{"in any order", `[{"id":` + w[1] + `},{"id":` + w[0] + `}]`, []int{1, 0}},
		{"a node's own null beside an answer", `[{"id":null,"error":{}},{"id":` + w[0] + `}]`, []int{-1, 0}},
		{"no id, a foreign id, an id answered twice", `[{"result":1},{"id":999999},{"id":` + w[1] + `},{"id":` + w[1] + `}]`, []int{-1, -1, 1, -1}},
		{"one object answering the batch", `{"id":` + w[1] + `,"result":1}`, []int{1}},
		{"one object under null", `{"id":null,"error":{}}`, []int{-1}},
		{"an id written as a string", `[{"id":"` + w[0] + `"}]`, []int{0}},
		{"not JSON-RPC", `upstream down`, nil},
	} {
		require.Equal(t, tc.want, batch.replyAnswers([]byte(tc.reply)), tc.name)
	}

	repeated := withWireIDs([]byte(`[{"id":1,"method":"a"},{"id":1,"method":"b"}]`))
	r := ids(repeated)
	require.Equal(t, []int{0, 1}, repeated.replyAnswers([]byte(`[{"id":`+r[1]+`},{"id":`+r[0]+`}]`)),
		"a reply that pairs whole with a batch that repeats an id is put in the batch's order")
	require.Equal(t, []int{1, -1}, repeated.replyAnswers([]byte(`[{"id":`+r[1]+`},{"id":null}]`)), "and one that does not pair whole is not")

	single := withWireIDs([]byte(`{"id":null,"method":"a"}`))
	require.Equal(t, []int{0}, single.replyAnswers([]byte(`{"id":`+ids(single)[0]+`}`)))
	require.Equal(t, []int{-1}, single.replyAnswers([]byte(`{"id":null}`)), "the node's own null is not the caller's")
	require.Nil(t, withWireIDs([]byte(`{"method":"a"}`)).replyAnswers([]byte(`{"id":null}`)), "a notification has no id to read")
}

// largeSplitReply is a node's reply to a batch of two the router sent, each object under its router id,
// the first's result size bytes long: the reply a split part's sender reads its pairing from.
func largeSplitReply(size int) (*wireRequest, []byte) {
	wire := withWireIDs([]byte(`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","id":2,"method":"b"}]`))
	reply := `[{"jsonrpc":"2.0","id":` + wire.elements[1].wire + `,"result":"0x` + strings.Repeat("ab", size/2) +
		`"},{"jsonrpc":"2.0","id":` + wire.elements[0].wire + `,"result":"0x1"}]`
	return wire, []byte(reply)
}

// A split part's sender reads which request each object of the node's reply answers on every attempt,
// and the reply may be tens of megabytes. It is read in place: what one read allocates is a small
// fraction of the reply, not a copy of it. Before, gjson.ParseBytes copied the whole reply into a string
// first (Parse(string(json))), one reply-sized allocation per attempt.
func TestReplyAnswers_AReplyIsReadWithoutACopy(t *testing.T) {
	const size = 8 << 20
	wire, reply := largeSplitReply(size)
	require.Equal(t, []int{1, 0}, wire.replyAnswers(reply))
	const runs = 5
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < runs; i++ {
		_ = wire.replyAnswers(reply)
	}
	runtime.ReadMemStats(&after)
	perRead := (after.TotalAlloc - before.TotalAlloc) / runs
	require.Less(t, perRead, uint64(size/8), "bytes allocated per read of a %d-byte reply", len(reply))
}

func BenchmarkReplyAnswers_LargeReply(b *testing.B) {
	wire, reply := largeSplitReply(8 << 20)
	b.ReportAllocs()
	b.SetBytes(int64(len(reply)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = wire.replyAnswers(reply)
	}
}

// MAG-5279 item 2: an id JSON-RPC 2.0 does not allow, anything but a string, a number or null, is not
// replaced, and neither is any other id of its batch. A node reads such a request its own way:
// go-ethereum takes an object or an array id for no valid id and refuses the request without running
// it (rpc/json.go, hasValidID). The router's id in its place would make the node run what the caller's
// own bytes do not let it run, a write included. The request goes as sent and its reply is not paired,
// as a request with an ambiguous id does.
func TestWithWireIDs_AnIDJSONRPCDoesNotAllowLeavesTheRequestAsSent(t *testing.T) {
	for _, body := range []string{
		`{"jsonrpc":"2.0","id":{"a":1},"method":"eth_sendRawTransaction","params":["0x01"]}`,
		`{"jsonrpc":"2.0","id":[1],"method":"eth_sendRawTransaction","params":["0x01"]}`,
		`{"jsonrpc":"2.0","id":true,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":false,"method":"eth_chainId"}`,
		`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},{"jsonrpc":"2.0","id":{},"method":"eth_sendRawTransaction","params":["0x01"]}]`,
	} {
		t.Run(body, func(t *testing.T) {
			request := withWireIDs([]byte(body))
			require.Equal(t, body, string(request.body), "the request goes as the caller sent it")
			require.Zero(t, request.ids)
			reply := []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`)
			restored, err := request.restoreCallerIDs(reply, true)
			require.NoError(t, err, "its reply is not paired")
			require.Equal(t, string(reply), string(restored))
		})
	}
	for _, id := range []string{`"s"`, `7`, `-1.5`, `null`} {
		t.Run("an allowed id "+id+" is replaced", func(t *testing.T) {
			request := withWireIDs([]byte(`{"jsonrpc":"2.0","id":` + id + `,"method":"eth_chainId"}`))
			require.Equal(t, 1, request.ids)
		})
	}
}

// MAG-5279 item 2: a batch that holds an element with an id and no method gets no router id, as
// common.JSONRPCBatchReplyMismatch does not pair it (batchIDsReadOtherwise). go-ethereum reads such an
// element as a response to a call of its own and answers nothing for it (rpc/handler.go,
// handleResponses), so under the router's ids its reply would hold fewer elements than the ids sent. The batch goes as the caller sent it and its reply is not paired. An element with no id, a
// notification or a member that is no request, leaves the others' ids replaced, as before.
func TestWithWireIDs_ABatchWithAnElementThatHasAnIDAndNoMethodGoesAsSent(t *testing.T) {
	const call = `{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}`
	for _, element := range []string{
		`{"jsonrpc":"2.0","id":1,"result":"0x1"}`,
		`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"x"}}`,
		`{"jsonrpc":"2.0","id":null,"result":"0x1"}`,
		`{"jsonrpc":"2.0","ID":1,"result":"0x1"}`,
		`{"jsonrpc":"2.0","id":1,"method":""}`,
		`{"jsonrpc":"2.0","id":1,"method":5}`,
		`{"jsonrpc":"2.0","id":1,"method":null}`,
	} {
		t.Run(element, func(t *testing.T) {
			body := "[" + element + "," + call + "]"
			request := withWireIDs([]byte(body))
			require.Equal(t, body, string(request.body), "the batch goes as the caller sent it")
			require.Zero(t, request.ids)
			reply := []byte(`[{"jsonrpc":"2.0","id":2,"result":"0x1"}]`)
			restored, err := request.restoreCallerIDs(reply, true)
			require.NoError(t, err, "its reply is not paired")
			require.Equal(t, string(reply), string(restored))
		})
	}
	for _, element := range []string{`{"jsonrpc":"2.0","method":"eth_chainId","params":[]}`, `{}`, `null`, `5`} {
		t.Run("an element with no id leaves the call's id replaced: "+element, func(t *testing.T) {
			request := withWireIDs([]byte("[" + element + "," + call + "]"))
			require.Equal(t, 1, request.ids)
		})
	}
}
