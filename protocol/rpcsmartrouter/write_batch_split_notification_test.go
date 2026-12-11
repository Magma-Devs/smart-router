package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A part of a split batch that holds notifications alone asks for no reply, and its node answers it
// with an empty 2xx (JSON-RPC 2.0: "The Server MUST NOT reply to a Notification"). That is the node's
// answer, not a malformed reply: the part is answered, its attempt is no node error, it is not asked
// again, and a write sent so is not unknown. It puts no object in the client's reply (Part I R-O: "A
// write element sent as a notification (no id) gets no reply element and never the router's unknown
// element"), so none of its attempts was returned to the client. A write notification keeps its
// place in Router-Write-Outcome, "-": it was forwarded without a verdict (R-O), since an empty reply
// shows nothing of whether the node took it.
func TestWriteBatchSplit_APartOfNotificationsAloneIsAnsweredByAnEmpty2xx(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	for _, tc := range []struct {
		name        string
		requests    []batchRequest
		quiet       string // the part of notifications alone
		posts       int    // how many requests hold the notification's method, across both providers
		method      string
		reply       string
		outcomeList string
	}{
		{
			"a read notification beside a write",
			[]batchRequest{{}, {write: true, id: `"w"`}},
			"read", 1, "eth_chainId",
			`[{"jsonrpc":"2.0","id":"w","result":` + recordedAnswer("eth_sendRawTransaction") + `}]`, "-, accepted",
		},
		{
			"a write notification beside a read",
			[]batchRequest{{id: `"r"`}, {write: true}},
			"write", 2, "eth_sendRawTransaction",
			`[{"jsonrpc":"2.0","id":"r","result":` + recordedAnswer("eth_chainId") + `}]`, "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(tc.requests)),
				upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, tc.reply, read.body, "no object for the notification")
			require.Equal(t, tc.outcomeList, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Empty(t, read.nodeError, "no node error reached the client")

			sent := 0
			for _, upstream := range upstreams {
				requests, _ := upstream.requestsHolding(tc.method)
				sent += requests
			}
			require.Equal(t, tc.posts, sent, "the notification is not asked again")

			lines := relayEnds()
			require.Len(t, lines, 1, "one relay_end for the request")
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(lines[0]), &event))
			require.Equal(t, relayOutcomeOK, event["outcome"], lines[0])
			attempts, _ := event["attempts"].([]any)
			quiet := 0
			for _, attempt := range attempts {
				fields, _ := attempt.(map[string]any)
				if fields["part"] != tc.quiet {
					continue
				}
				quiet++
				require.NotEqual(t, relayOutcomeNodeError, fields["outcome"], "an empty 2xx to a notification is no node error: %v", fields)
				require.Equal(t, false, fields["returned_to_client"], "the part put nothing in the client's reply: %v", fields)
			}
			require.Positive(t, quiet, "the %s part's attempts: %v", tc.quiet, attempts)
		})
	}
}
