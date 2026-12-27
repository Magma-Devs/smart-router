package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// splitBatchNode answers each request of the batch it gets, a write after writeTakes and a read after
// readTakes.
func splitBatchNode(readTakes, writeTakes time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var requests []struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.Unmarshal(body, &requests)
		answers := make([]string, 0, len(requests))
		for _, request := range requests {
			result, takes := `{"number":"0x64","hash":"0x88e96d4537bea4d9c05d12549907b32561d3bf31f45aae734cdc119f13406cb6"}`, readTakes
			if request.Method == "eth_sendRawTransaction" {
				result, takes = recordedAnswer(request.Method), writeTakes
			}
			time.Sleep(takes)
			answers = append(answers, `{"jsonrpc":"2.0","id":`+string(request.ID)+`,"result":`+result+`}`)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[" + strings.Join(answers, ",") + "]"))
	}
}

func splitBatchOfABlockAndAWrite() string {
	return "[" + ethRequest("eth_getBlockByNumber", `["0x64",false]`) + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]"
}

// A split batch is one client request on the families that count one: its size and its reply's once,
// as the client sent and got them, and one observation of the router's own time, with the time either
// part was at a provider taken out once.
func TestWriteBatchSplit_TheRequestIsCountedOnceOnSizeAndOwnLatency(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const readTakes, writeTakes = 600 * time.Millisecond, 900 * time.Millisecond
	server := newCacheRouter(t, nil, []relayEndNode{{"node-a", splitBatchNode(readTakes, writeTakes)}}, nil)
	series := metricsOf(server)
	body := splitBatchOfABlockAndAWrite()
	start := time.Now()
	result, err := sendRelayEnd(t, server, 9500, relayEndShortWait, "", body)
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), writeTakes, "premise: the client waited for both parts")

	for _, family := range []struct {
		sizes, bytes string
		want         int
	}{
		{"smartrouter_request_size_bytes", "smartrouter_request_bytes_total", len(body)},
		{"smartrouter_reply_size_bytes", "smartrouter_reply_bytes_total", len(result.Reply.Data)},
	} {
		sizes := series(t, family.sizes, nil)
		require.Len(t, sizes, 1, family.sizes)
		require.EqualValues(t, 1, sizes[0].GetHistogram().GetSampleCount(), "%s: once, not once per part", family.sizes)
		require.EqualValues(t, family.want, sizes[0].GetHistogram().GetSampleSum(), family.sizes)
		bytes := series(t, family.bytes, nil)
		require.Len(t, bytes, 1, "%s: under the batch's method, not under each part's", family.bytes)
		require.EqualValues(t, family.want, bytes[0].GetCounter().GetValue(), family.bytes)
	}

	own := series(t, "smartrouter_own_latency_milliseconds", nil)
	require.Len(t, own, 1)
	require.EqualValues(t, 1, own[0].GetHistogram().GetSampleCount(), "one observation, not one per part")
	ms := own[0].GetHistogram().GetSampleSum()
	require.Less(t, ms, float64(readTakes.Milliseconds()), "no part's time at its provider is the router's")
	require.Positive(t, ms, "the parts' times overlap: taken out once each, they would leave nothing")
}

// The cache keeps no write, so a split batch's one event says what the cache step did for its reads:
// the read part's cache object, not the write part's "bypassed", and the read part's merge object when
// it waited on another request's answer.
func TestWriteBatchSplit_TheEventCarriesTheReadPartsCacheAndMerge(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	cache, _ := valkeyCacheForTest(t)
	server, _ := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", splitBatchNode(400*time.Millisecond, 0)})
	events := captureRelayEnds(t)
	body := splitBatchOfABlockAndAWrite()
	const first = 9510
	for _, answer := range sendTogether(t, server, first, []string{body, body}) {
		require.NoError(t, answer.err)
	}

	var merges []map[string]any
	for guid := uint64(first); guid < first+2; guid++ {
		object := cacheObjectOf(t, events(), guid)
		require.Equal(t, "not_found", object["lookup"], "the read part looked the cache up: %v", object)
		require.NotEmpty(t, object["key"])
		if merge := mergeOf(t, events(), guid); merge != nil {
			merges = append(merges, merge)
		}
	}
	require.Len(t, merges, 1, "one read went to the provider and the other waited on it")
	require.Equal(t, common.CacheMergeLayerPod, merges[0]["layer"])
	require.Equal(t, common.CacheMergeServed, merges[0]["ending"])
}
