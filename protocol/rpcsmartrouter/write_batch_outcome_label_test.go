package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// evmBatchNode is a node that answers each request of a batch under the id it was sent: a write with
// write, any other with read, each the members of a reply object after its id. With writeStatus set, a
// batch that holds a write is answered with that status and no reply.
func evmBatchNode(t *testing.T, read, write string, writeStatus int) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var requests []struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.Unmarshal(body, &requests)
		answers := make([]string, 0, len(requests))
		for _, request := range requests {
			answer := read
			if request.Method == "eth_sendRawTransaction" {
				if writeStatus != 0 {
					w.WriteHeader(writeStatus)
					return
				}
				answer = write
			}
			answers = append(answers, `{"jsonrpc":"2.0","id":`+string(request.ID)+`,`+answer+`}`)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[" + strings.Join(answers, ",") + "]"))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// A batch that holds a write counts once on smartrouter_requests_outcome_total, and its two labels
// answer two questions (Part I R-D): outcome is its worst element's, and write_outcome "carries the
// worst transaction outcome (unknown > rejected > not_sent > accepted)", read from the per-request
// Router-Write-Outcome. So a read the node refuses beside an accepted write counts caller_error and
// accepted. Read as one value, the list was no outcome of the closed list, and counted none.
func TestWriteBatch_TheOutcomeCounterCarriesTheWorstTransactionOutcome(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const (
		served       = `"result":"0x1"`
		badParams    = `"error":{"code":-32602,"message":"invalid argument 0: too many arguments"}`
		noFunds      = `"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}`
		alreadyKnown = `"error":{"code":-32000,"message":"already known"}`
		traceGet     = `{"jsonrpc":"2.0","id":"t","method":"trace_get","params":["0x5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6",["0x0"]]}`
	)
	accepted := `"result":"` + evmRawTxHash0 + `"`
	write, otherWrite := sendRawTransactionRequest(`"w"`, evmRawTx), sendRawTransactionRequest(`"w2"`, evmRawTx)
	batch := func(requests ...string) string { return "[" + strings.Join(requests, ",") + "]" }
	pin := map[string]string{common.SELECT_PROVIDER_HEADER_NAME: "no-such-provider"}
	reads := func(count int) []string {
		requests := make([]string, count)
		for i := range requests {
			requests[i] = chainIDRequest
		}
		return requests
	}
	for _, tc := range []struct {
		name         string
		batch        string
		read, write  string
		writeStatus  int
		headers      map[string]string
		header       string
		outcome      metrics.RequestOutcome
		writeOutcome string
	}{
		{"two writes, every copy may have run", batch(write, otherWrite), served, "", 503, nil, "unknown, unknown", metrics.RequestOutcomeOutcomeUnknown, metrics.WriteOutcomeUnknown},
		{"a read and a write, every copy may have run", batch(chainIDRequest, write), served, "", 503, nil, "-, unknown", metrics.RequestOutcomeOutcomeUnknown, metrics.WriteOutcomeUnknown},
		{"a read and an accepted write", batch(chainIDRequest, write), served, accepted, 0, nil, "-, accepted", metrics.RequestOutcomeAnswer, metrics.WriteOutcomeAccepted},
		{"a read and a write the node already knows", batch(chainIDRequest, write), served, alreadyKnown, 0, nil, "-, accepted", metrics.RequestOutcomeAnswer, metrics.WriteOutcomeAccepted},
		{"a read the node refuses, and an accepted write", batch(chainIDRequest, write), badParams, accepted, 0, nil, "-, accepted", metrics.RequestOutcomeCallerError, metrics.WriteOutcomeAccepted},
		{"a read, and a write every copy refuses for its funds: the node's element goes back and states none", batch(chainIDRequest, write), served, noFunds, 0, nil, "", metrics.RequestOutcomeCallerError, metrics.WriteOutcomeNone},
		{"the write is past the header's 100 values", batch(append(reads(100), write)...), served, accepted, 0, nil, strings.Repeat("-, ", 100) + "see-log", metrics.RequestOutcomeAnswer, metrics.WriteOutcomeAccepted},
		{"a batch refused for an add-on", batch(traceGet, write), served, accepted, 0, nil, "-, not_sent", metrics.RequestOutcomeRequestRefused, metrics.WriteOutcomeNotSent},
		{"a read and a write pinned to a name the router does not have", batch(chainIDRequest, write), served, accepted, 0, pin, "-, not_sent", metrics.RequestOutcomeRequestRefused, metrics.WriteOutcomeNotSent},
		{"two writes pinned to a name the router does not have", batch(write, otherWrite), served, accepted, 0, pin, "not_sent, not_sent", metrics.RequestOutcomeRequestRefused, metrics.WriteOutcomeNotSent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			iface := writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", tc.batch)
			iface.headers = tc.headers
			read := countedListenerRouter(t, counters, iface,
				evmBatchNode(t, tc.read, tc.write, tc.writeStatus), evmBatchNode(t, tc.read, tc.write, tc.writeStatus))()
			require.Equal(t, tc.header, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "what the client was told: %d %s", read.status, read.body)
			require.Eventually(t, func() bool { return counters.sum(t, "smartrouter_requests_outcome_total", nil) >= 1 }, 5*time.Second, 10*time.Millisecond,
				"counted: %d %s", read.status, read.body)
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "exactly one request counted")
			require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total",
				map[string]string{"outcome": string(tc.outcome), "write": "true", "write_outcome": tc.writeOutcome}),
				"counted as %s with write_outcome %s: %d %s", tc.outcome, tc.writeOutcome, read.status, read.body)
		})
	}
}

// The worst outcome is read from every write of a split batch, whatever their order and past the
// header's 100 values.
func TestSplitWriteOutcomeHeaders_TheWorstOutcomeIsReadFromEveryWrite(t *testing.T) {
	for _, tc := range []struct {
		name     string
		requests int
		outcomes map[int]string
		router   map[int]string
		worst    string
	}{
		{"the values differ", 3, map[int]string{1: writeOutcomeAccepted, 2: writeOutcomeUnknown}, nil, writeOutcomeUnknown},
		{"in either order", 3, map[int]string{1: writeOutcomeUnknown, 2: writeOutcomeAccepted}, nil, writeOutcomeUnknown},
		{"the router's own object for one write", 3, map[int]string{1: writeOutcomeAccepted, 2: ""}, map[int]string{2: writeOutcomeRejected}, writeOutcomeRejected},
		{"past the header's 100 values", 151, map[int]string{0: writeOutcomeAccepted, 150: writeOutcomeNotSent}, nil, writeOutcomeNotSent},
		{"no write states one", 2, map[int]string{1: ""}, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			split := &writeBatchSplit{elements: make([]chainlib.BatchElement, tc.requests)}
			_, worst := splitWriteOutcomeHeaders([]pairingtypes.Metadata{}, split, writeValues{outcomes: tc.outcomes}, tc.router)
			require.Equal(t, tc.worst, worst)
		})
	}
}

// A batch that holds a write and is pinned to a name the router does not have is refused whole, as
// main refuses it (MAG-3800): HTTP 400, one REQUEST_REFUSED object under id null. Its body states the
// outcome, as every router reply to a write does (Part IV section 4, "error.data"), for a client that
// reads the body alone: Part I R-C gives a refused batch "data.write_outcome: not_sent when it holds a
// write". The per-request Router-Write-Outcome list is no one value, so the body reads the outcome its
// writes share (RelayResult.BatchWriteOutcome), and names no hash: a batch's one object names no write.
func TestWriteBatch_APinnedRefusalStatesNotSentInItsBody(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	accepted := `"result":"` + evmRawTxHash0 + `"`
	write, otherWrite := sendRawTransactionRequest(`"w"`, evmRawTx), sendRawTransactionRequest(`"w2"`, evmRawTx)
	for _, tc := range []struct {
		name, body, id, header string
		txHash                 bool
	}{
		{"a read and a write", "[" + chainIDRequest + "," + write + "]", "null", "-, not_sent", false},
		{"two writes", "[" + write + "," + otherWrite + "]", "null", "not_sent, not_sent", false},
		{"one write in a batch", "[" + write + "]", "null", "not_sent", false},
		{"a lone write, as on main", write, `"w"`, "not_sent", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iface := writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", tc.body)
			iface.headers = map[string]string{common.SELECT_PROVIDER_HEADER_NAME: "no-such-provider"}
			read := countedListenerRouter(t, newOutcomeCounters(t), iface,
				evmBatchNode(t, `"result":"0x1"`, accepted, 0), evmBatchNode(t, `"result":"0x1"`, accepted, 0))()
			require.Equal(t, http.StatusBadRequest, read.status, read.body)
			require.Equal(t, tc.id, gjson.Get(read.body, "id").Raw, "one error object: %s", read.body)
			require.Equal(t, int64(chainlib.RouterReplyRequestRefused.Code), gjson.Get(read.body, "error.code").Int(), read.body)
			require.Equal(t, tc.header, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), read.body)
			require.Equal(t, "not_sent", gjson.Get(read.body, "error.data.write_outcome").String(),
				"the body states the outcome (Router-Tx-Hash %q): %s", read.header.Get(common.TX_HASH_HEADER_NAME), read.body)
			require.Equal(t, tc.txHash, gjson.Get(read.body, "error.data.tx_hash").Exists(), read.body)
		})
	}
}
