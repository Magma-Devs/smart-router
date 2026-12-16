package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A split batch's Router-Write-Outcome and Router-Tx-Hash carry one value per request of the batch, in
// the batch's order, "-" for a read (Part I §2: "on a batch, one value per element in the client's
// element order, - for a read element"; R-O, Q113), as the add-on refusal's do: never the write
// part's single value, which a client reading the header by position would put on the read.
func TestWriteBatchSplit_OutcomeHeadersHoldOneValuePerRequestInTheBatchsOrder(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	for _, tc := range []struct {
		name     string
		requests []batchRequest
		outcome  string
	}{
		{"read then write", []batchRequest{{id: `"r"`}, {write: true, id: `"w"`}}, "-, " + writeOutcomeAccepted},
		{"write then read", []batchRequest{{write: true, id: `"w"`}, {id: `"r"`}}, writeOutcomeAccepted + ", -"},
		{"a read notification between", []batchRequest{{id: `"r"`}, {}, {write: true, id: `"w"`}}, "-, -, " + writeOutcomeAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
			body := b.body(tc.requests)
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", body), upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, tc.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Len(t, read.header.Values(common.WRITE_OUTCOME_HEADER_NAME), 1, "one header, a list")
			hashes := strings.Split(read.header.Get(common.TX_HASH_HEADER_NAME), ", ")
			require.Len(t, hashes, len(tc.requests), "Router-Tx-Hash: one value per request: %q", read.header.Get(common.TX_HASH_HEADER_NAME))
			for i, request := range tc.requests {
				if request.write {
					require.True(t, strings.HasPrefix(hashes[i], "0x"), "the write's own hash at its place: %q", hashes[i])
				} else {
					require.Equal(t, "-", hashes[i], "a read's place")
				}
			}
		})
	}
}

// A split batch writes one relay_end (Part I R-O), and the client's reply is put back together from
// both parts, so returned_to_client is read per part (docs/RELAY-END-EVENT.md): one attempt of each
// part whose reply supplied its objects, none of a part whose objects are all the router's own. The
// outcome is the worse part's.
func TestWriteBatchSplit_ReturnedToClientIsReadPerPart(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	for _, tc := range []struct {
		name       string
		readStatus int
		outcome    string
		returned   map[string]int
	}{
		{"both parts answered", 0, relayOutcomeOK, map[string]int{"read": 1, "write": 1}},
		{"the read unanswered, the write accepted", http.StatusServiceUnavailable, relayOutcomeNoAnswer, map[string]int{"write": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
			if tc.readStatus != 0 {
				for _, upstream := range upstreams {
					upstream.status["eth_chainId"] = tc.readStatus
				}
			}
			body := b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}})
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", body), upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, "-, "+writeOutcomeAccepted, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1, "one relay_end for the request")
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(lines[0]), &event))
			require.Equal(t, tc.outcome, event["outcome"], "the worse part's")
			returned := map[string]int{}
			attempts, _ := event["attempts"].([]any)
			require.NotEmpty(t, attempts)
			for _, attempt := range attempts {
				fields, _ := attempt.(map[string]any)
				if fields["returned_to_client"] == true {
					part, _ := fields["part"].(string)
					returned[part]++
				}
			}
			require.Equal(t, tc.returned, returned, "returned_to_client by part")
		})
	}
}

// A split batch is one client request: one end-to-end latency sample, under the batch's method, not
// one per part.
func TestWriteBatchSplit_TheRequestIsOneLatencySample(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	registry := prometheus.NewRegistry()
	b := batchInterfaces[0]
	upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
	iface := writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}}))
	iface.metrics = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	read := startFailedReplyRouter(t, iface, upstreams[0].url, upstreams[1].url)()
	require.Equal(t, http.StatusOK, read.status, read.body)
	families, err := registry.Gather()
	require.NoError(t, err)
	samples := uint64(0)
	for _, family := range families {
		if family.GetName() != "smartrouter_end_to_end_latency_milliseconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			samples += metric.GetHistogram().GetSampleCount()
		}
	}
	require.EqualValues(t, 1, samples, "one sample for the client's request")
}

// A split batch is one client request on smartrouter_requests_outcome_total too (Part I R-D: one
// relay_end, one increment of the per-request counter): sendWriteBatchSplit counts it once, from the
// request's one event, and it counts answer only when both parts answered.
func TestWriteBatchSplit_TheRequestIsCountedOnceOnTheOutcomeCounter(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, b := range batchInterfaces {
		readMethod := gjson.Get(b.read(`1`), "method").String()
		for _, tc := range []struct {
			name string
			// readStatus, when set, is every upstream's status for the read, with an empty body.
			readStatus int
			answer     float64
		}{
			{"both parts answered", 0, 1},
			{"the read part failed", http.StatusServiceUnavailable, 0},
		} {
			t.Run(b.name+"/"+tc.name, func(t *testing.T) {
				counters := newOutcomeCounters(t)
				upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
				for _, upstream := range upstreams {
					if tc.readStatus != 0 {
						upstream.status[readMethod] = tc.readStatus
					}
				}
				iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}}))
				read := countedListenerRouter(t, counters, iface, upstreams[0].url, upstreams[1].url)()
				require.Eventually(t, func() bool { return counters.sum(t, "smartrouter_requests_outcome_total", nil) >= 1 }, 5*time.Second, 10*time.Millisecond,
					"counted: %d %s", read.status, read.body)
				time.Sleep(100 * time.Millisecond)
				require.Equal(t, 1.0, counters.sum(t, "smartrouter_requests_outcome_total", nil), "the client's request, counted once: %d %s", read.status, read.body)
				require.Equal(t, tc.answer, counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{"outcome": string(metrics.RequestOutcomeAnswer)}),
					"answer only when both parts answered: %d %s", read.status, read.body)
			})
		}
	}
}

// A split batch's reply names the client's whole batch in Router-User-Request-Type, its methods in
// the batch's order, as the reply to any other batch does: not the write part's method, whose
// headers the reply carries. So does the listener's refusal of a pin to a name the router does not
// have (TestWriteBatchReply_APinToANameTheRouterDoesNotHaveIsTheListenersRefusal).
func TestWriteBatchSplit_TheReplyNamesTheClientsWholeBatch(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			requests := []batchRequest{{id: `"r"`}, {write: true, id: `"w"`}, {id: `"r2"`}}
			upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
			read := startFailedReplyRouter(t, writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)), upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, read.status, read.body)
			readMethod, writeMethod := gjson.Get(b.read(`1`), "method").String(), gjson.Get(b.write(`1`), "method").String()
			require.Equal(t, readMethod+"&"+writeMethod+"&"+readMethod, read.header.Get(common.USER_REQUEST_TYPE))
			require.Len(t, read.header.Values(common.USER_REQUEST_TYPE), 1)
		})
	}
}
