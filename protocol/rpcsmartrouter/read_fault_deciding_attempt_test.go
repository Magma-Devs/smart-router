package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A read whose attempts all meet a fault held until another provider answers makes one attempt
// past the retry limit, its deciding attempt, when a provider not yet asked could take it. These
// tests run four primaries, one more than the default retry limit lets a read try before it stops,
// and a backup, through the real listener.

// decidingAttemptReads are the reads the deciding attempt is made for: each interface's held error
// document, GraphQL's included.
func decidingAttemptReads() []nodeErrorDocumentRead {
	reads := nodeErrorDocumentReads()
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceGraphQL {
			reads = append(reads, nodeErrorDocumentRead{
				"GraphQL: an errors list inside a 200", iface,
				refusalReply{http.StatusOK, `{"data":null,"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`},
				refusalReply{http.StatusOK, gatewayPeerAnswer},
			})
		}
	}
	return reads
}

// upstreams starts n upstreams answering reply, all counted in hits.
func upstreams(t *testing.T, n int, reply refusalReply, hits *atomic.Int64) []string {
	t.Helper()
	urls := make([]string, 0, n)
	for range n {
		urls = append(urls, countingUpstream(t, reply, hits))
	}
	return urls
}

// TestRead_ADecidingAttemptReachesTheBackupPastFourPrimaries: four primaries answer every read with
// the same error document, and the backup answers it. Each read asks the four, then the backup, which
// answers: the caller gets the answer, and each primary is counted once per read and benched at
// --bench-after. Then the reads go to the backup.
func TestRead_ADecidingAttemptReachesTheBackupPastFourPrimaries(t *testing.T) {
	rand.InitRandomSeed()
	const threshold, primaries = 3, 4
	for _, read := range decidingAttemptReads() {
		t.Run(read.name, func(t *testing.T) {
			benchAfter(t, threshold)
			var primaryHits, backupHits atomic.Int64
			send, endpoints := startFailedReplyRouterWithTiers(t, read.iface,
				upstreams(t, primaries, read.fault, &primaryHits), upstreams(t, 1, read.answer, &backupHits))
			for reads := 1; reads <= threshold; reads++ {
				clientRead := send()
				require.Equal(t, http.StatusOK, clientRead.status, "read %d: the caller gets the backup's answer: %s", reads, clientRead.body)
				require.Equal(t, int64(primaries*reads), primaryHits.Load(), "read %d: every primary is asked", reads)
				require.Equal(t, int64(reads), backupHits.Load(), "read %d: the backup answers", reads)
				for i, primary := range endpoints[:primaries] {
					require.Equal(t, uint64(reads), primary.ConnectionRefusals, "read %d: primary %d is counted once", reads, i)
					require.Equal(t, reads < threshold, primary.IsEnabled(), "read %d: primary %d is benched at --bench-after", reads, i)
				}
			}
			clientRead := send()
			require.Equal(t, http.StatusOK, clientRead.status)
			require.Equal(t, int64(primaries*threshold), primaryHits.Load(), "with every primary benched, the read goes to the backup")
			require.Equal(t, int64(threshold+1), backupHits.Load())
			require.Zero(t, endpoints[primaries].ConnectionRefusals, "the backup is not counted")
		})
	}
}

// TestRead_ADecidingAttemptThatFailsAlikeCountsNothing: four primaries and two backups answer every
// read with the same error document. Each read makes exactly one attempt past the four, and no
// provider is counted.
func TestRead_ADecidingAttemptThatFailsAlikeCountsNothing(t *testing.T) {
	rand.InitRandomSeed()
	const threshold, primaries = 3, 4
	for _, read := range decidingAttemptReads() {
		t.Run(read.name, func(t *testing.T) {
			benchAfter(t, threshold)
			var hits atomic.Int64
			send, endpoints := startFailedReplyRouterWithTiers(t, read.iface,
				upstreams(t, primaries, read.fault, &hits), upstreams(t, 2, read.fault, &hits))
			relayEnds := captureRelayEnds(t)
			for reads := 1; reads <= 2*threshold; reads++ {
				read := send()
				require.Equal(t, int64((primaries+1)*reads), hits.Load(), "read %d: the four primaries, then one deciding attempt", reads)
				require.Equal(t, "ErrorToleranceExceeded", relayEndStopReason(t, relayEnds, read), "read %d", reads)
			}
			for i, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
			}
		})
	}
}

// TestRead_TheRetryLimitIsUnchangedWhereNoDecidingAttemptIsMade covers the reads the deciding
// attempt leaves as they were, over JSON-RPC:
//   - three primaries and a backup: the backup is the fourth attempt within the retry limit, as before;
//   - four primaries and no backup: no provider is left, so the read ends after the four;
//   - four primaries, one of which fails another way (a page, counted at once): the read ends after
//     the four, the backup is not asked, and only the provider whose page is counted at once is counted.
func TestRead_TheRetryLimitIsUnchangedWhereNoDecidingAttemptIsMade(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	var jsonRPC failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceJsonRPC {
			jsonRPC = iface
		}
	}
	fault := refusalReply{http.StatusOK, jsonRPCInternalError}
	answer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":77,"result":"0x10"}`}

	t.Run("three primaries and a backup", func(t *testing.T) {
		benchAfter(t, threshold)
		var primaryHits, backupHits atomic.Int64
		send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC, upstreams(t, 3, fault, &primaryHits), upstreams(t, 1, answer, &backupHits))
		clientRead := send()
		require.Equal(t, http.StatusOK, clientRead.status)
		require.Equal(t, int64(3), primaryHits.Load())
		require.Equal(t, int64(1), backupHits.Load())
		for i, primary := range endpoints[:3] {
			require.Equal(t, uint64(1), primary.ConnectionRefusals, "primary %d", i)
		}
	})

	t.Run("four primaries and no backup", func(t *testing.T) {
		benchAfter(t, threshold)
		var hits atomic.Int64
		send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC, upstreams(t, 4, fault, &hits), nil)
		relayEnds := captureRelayEnds(t)
		for reads := 1; reads <= 2*threshold; reads++ {
			read := send()
			require.Equal(t, int64(4*reads), hits.Load(), "read %d: the four primaries, and no more", reads)
			require.Equal(t, "ErrorToleranceExceeded", relayEndStopReason(t, relayEnds, read), "read %d: it ends at the retry limit", reads)
		}
		for i, endpoint := range endpoints {
			require.True(t, endpoint.IsEnabled(), "endpoint %d", i)
			require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d", i)
		}
	})

	t.Run("four primaries, one failing another way", func(t *testing.T) {
		benchAfter(t, 10)
		var primaryHits, backupHits atomic.Int64
		primaryURLs := append(upstreams(t, 3, fault, &primaryHits), upstreams(t, 1, refusalReply{http.StatusOK, graphQLTestPage}, &primaryHits)...)
		send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC, primaryURLs, upstreams(t, 1, answer, &backupHits))
		send()
		require.Equal(t, int64(4), primaryHits.Load())
		require.Zero(t, backupHits.Load(), "no deciding attempt after a failure of another kind")
		for i, primary := range endpoints[:3] {
			require.Zero(t, primary.ConnectionRefusals, "primary %d: its error document is held, and nothing answered", i)
		}
		require.Equal(t, uint64(1), endpoints[3].ConnectionRefusals, "the page is counted at once")
	})
}

// relayEndStopReason is the stop reason of the relay_end the router wrote for the request read
// answered.
func relayEndStopReason(t *testing.T, relayEnds func() []string, read failedReplyClientRead) string {
	t.Helper()
	guid, err := strconv.ParseUint(read.guid, 10, 64)
	require.NoError(t, err, "the reply carries the request's guid")
	var event struct {
		StopReason string `json:"stop_reason"`
	}
	require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, relayEnds(), guid)), &event))
	return event.StopReason
}
