package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279 item 3, ticket test 3: a batch holding a read and a write is split by kind before any copy
// leaves. The read goes to one provider, as a read does; the write to every provider, once each, as a
// write does; neither travels with the other. The client gets one batch reply, each request's answer
// under its own id, in the batch's order. On JSON-RPC and on Tendermint RPC.
func TestWriteBatchSplit_TheReadGoesToOneProviderAndTheWriteToEveryProviderOnce(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
			body := b.body([]batchRequest{{id: `1`}, {write: true, id: `"w"`}})
			read := startFailedReplyRouter(t, writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", body), upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, read.status, read.body)

			readMethod, writeMethod := gjson.Get(b.read(`1`), "method").String(), gjson.Get(b.write(`1`), "method").String()
			require.Eventually(t, func() bool {
				_, first := upstreams[0].requestsHolding(writeMethod)
				_, second := upstreams[1].requestsHolding(writeMethod)
				return first == 1 && second == 1
			}, 3*time.Second, 10*time.Millisecond, "the write goes to every provider")
			time.Sleep(100 * time.Millisecond)
			readRequests, readTimes := 0, 0
			for _, upstream := range upstreams {
				requests, times := upstream.requestsHolding(readMethod)
				readRequests += requests
				readTimes += times
				_, writeTimes := upstream.requestsHolding(writeMethod)
				require.Equal(t, 1, writeTimes, "the write goes to every provider once")
				for _, methods := range upstream.postsOf() {
					require.Len(t, methods, 1, "the read and the write travel apart, each as a request alone: %v", methods)
				}
			}
			require.Equal(t, 1, readRequests, "the read goes to one provider")
			require.Equal(t, 1, readTimes)

			var objects []json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(read.body), &objects), read.body)
			require.Len(t, objects, 2)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":1,"result":`+recordedAnswer(readMethod)+`}`, string(objects[0]))
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer(writeMethod)+`}`, string(objects[1]))
		})
	}
}

// The reads of a split batch go as one read batch and its writes as one write batch, each in the
// batch's order; the client's reply holds every request with an id, under its id, in the batch's
// order, and nothing for a notification.
func TestWriteBatchSplit_SeveralReadsAndWritesKeepTheBatchsOrder(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
	requests := []batchRequest{{id: `1`}, {write: true, id: `"w1"`}, {}, {id: `"r3"`}, {write: true, id: `"w2"`}}
	read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)), upstreams[0].url, upstreams[1].url)()
	require.Equal(t, http.StatusOK, read.status, read.body)

	require.Eventually(t, func() bool {
		first, _ := upstreams[0].requestsHolding("eth_sendRawTransaction")
		second, _ := upstreams[1].requestsHolding("eth_sendRawTransaction")
		return first == 1 && second == 1
	}, 3*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	readBatches := 0
	for _, upstream := range upstreams {
		for _, methods := range upstream.postsOf() {
			switch methods[0] {
			case "eth_sendRawTransaction":
				require.Equal(t, []string{"eth_sendRawTransaction", "eth_sendRawTransaction"}, methods, "the writes go together, in order")
			default:
				require.Equal(t, []string{"eth_chainId", "eth_chainId", "eth_chainId"}, methods, "the reads go together, the notification among them")
				readBatches++
			}
		}
	}
	require.Equal(t, 1, readBatches, "the reads go to one provider")

	var objects []json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(read.body), &objects), read.body)
	ids := make([]string, 0, len(objects))
	for _, object := range objects {
		ids = append(ids, gjson.GetBytes(object, "id").Raw)
	}
	require.Equal(t, []string{`1`, `"w1"`, `"r3"`, `"w2"`}, ids, "every request with an id, in the batch's order")
}

// A batch of reads alone is not split: it goes as one batch to one provider, as before.
func TestWriteBatchSplit_ABatchOfReadsIsNotSplit(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	b := batchInterfaces[0]
	upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
	iface := failedReplyInterfaces()[0]
	iface.body = b.body([]batchRequest{{id: `1`}, {id: `2`}})
	read := startFailedReplyRouter(t, iface, upstreams[0].url, upstreams[1].url)()
	require.Equal(t, http.StatusOK, read.status, read.body)
	posts := append(upstreams[0].postsOf(), upstreams[1].postsOf()...)
	require.Equal(t, [][]string{{"eth_chainId", "eth_chainId"}}, posts, "one batch, to one provider")
	require.JSONEq(t, `[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`, read.body)
}

// When the reads of a split batch get no answer, each read gets the router's compact object and the
// write keeps the node's answer; the reply is HTTP 200 and carries the write's outcome headers.
func TestWriteBatchSplit_AReadNoProviderAnswersGetsTheRoutersObject(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
	for _, upstream := range upstreams {
		upstream.status["eth_chainId"] = http.StatusServiceUnavailable
	}
	read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}})), upstreams[0].url, upstreams[1].url)()
	require.Equal(t, http.StatusOK, read.status, read.body)
	var objects []json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(read.body), &objects), read.body)
	require.Len(t, objects, 2)
	requireCompactReadObject(t, objects[0], `"r"`, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request.")
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer("eth_sendRawTransaction")+`}`, string(objects[1]))
}
