package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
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

// TestRead_TheDecidingAttemptGoesToTheBackupTier: with more primaries than the retry limit lets a
// read try, the deciding attempt still goes to the backup tier, not to another primary: selection
// offers primaries first, and another primary would fail alike. The backup answers each read, and
// every primary is counted for the reads it was asked and benched at --bench-after.
func TestRead_TheDecidingAttemptGoesToTheBackupTier(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	var jsonRPC, rest failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		switch iface.apiInterface {
		case spectypes.APIInterfaceJsonRPC:
			jsonRPC = iface
		case spectypes.APIInterfaceRest:
			rest = iface
		}
	}
	jsonRPCAnswer := refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":77,"result":"0x10"}`}
	for _, tc := range []struct {
		name       string
		iface      failedReplyInterface
		fault      refusalReply
		answer     refusalReply
		primaries  int
		retryLimit int
	}{
		{"JSON-RPC: five primaries", jsonRPC, refusalReply{http.StatusOK, jsonRPCInternalError}, jsonRPCAnswer, 5, relaycore.DefaultRelayRetryLimit},
		{"JSON-RPC: six primaries", jsonRPC, refusalReply{http.StatusOK, jsonRPCInternalError}, jsonRPCAnswer, 6, relaycore.DefaultRelayRetryLimit},
		{"REST: five primaries", rest, refusalReply{http.StatusInternalServerError, restInternalError}, refusalReply{http.StatusOK, `{"block":{"header":{"height":"17"}}}`}, 5, relaycore.DefaultRelayRetryLimit},
		{"JSON-RPC: four primaries under a retry limit of 2", jsonRPC, refusalReply{http.StatusOK, jsonRPCInternalError}, jsonRPCAnswer, 4, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, threshold)
			originalLimit := relaycore.RelayRetryLimit
			relaycore.RelayRetryLimit = tc.retryLimit
			t.Cleanup(func() { relaycore.RelayRetryLimit = originalLimit })
			var primaryHits, backupHits atomic.Int64
			send, endpoints := startFailedReplyRouterWithTiers(t, tc.iface,
				upstreams(t, tc.primaries, tc.fault, &primaryHits), upstreams(t, 1, tc.answer, &backupHits))
			primaries, backup := endpoints[:tc.primaries], endpoints[tc.primaries]
			attemptsBeforeTheLimit := int64(tc.retryLimit + 1)
			benched := func() int {
				n := 0
				for _, primary := range primaries {
					if !primary.IsEnabled() {
						n++
					}
				}
				return n
			}
			for reads := int64(1); benched() < tc.primaries; reads++ {
				require.LessOrEqual(t, reads, int64(4*tc.primaries), "every primary is benched within a bounded number of reads")
				hitsBefore := primaryHits.Load()
				clientRead := send()
				require.Equal(t, http.StatusOK, clientRead.status, "read %d: the caller gets the backup's answer: %s", reads, clientRead.body)
				require.Equal(t, reads, backupHits.Load(), "read %d: the backup answers every read", reads)
				require.LessOrEqual(t, primaryHits.Load()-hitsBefore, attemptsBeforeTheLimit, "read %d: no more primaries than the retry limit lets a read try", reads)
			}
			var counted uint64
			for i, primary := range primaries {
				require.Equal(t, uint64(threshold), primary.ConnectionRefusals, "primary %d is benched at --bench-after", i)
				counted += primary.ConnectionRefusals
			}
			require.Equal(t, uint64(primaryHits.Load()), counted, "every time a primary was asked, it was counted")
			require.Zero(t, backup.ConnectionRefusals, "the backup is not counted")
		})
	}
}

// TestRead_TheDecidingAttemptIsTheOnlyCallPastTheLimit: four primaries fault and every backup is
// silent. The deciding attempt goes to one backup and waits for it; no hedge goes to another, so the
// read makes exactly five calls, and only the backup asked is counted, for its silence.
func TestRead_TheDecidingAttemptIsTheOnlyCallPastTheLimit(t *testing.T) {
	rand.InitRandomSeed()
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = time.Second
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })
	benchAfter(t, 1)
	var jsonRPC failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceJsonRPC {
			jsonRPC = iface
		}
	}
	var primaryHits atomic.Int64
	var backupArrivals [3]atomic.Int32
	backups := []string{hangingUpstream(t, &backupArrivals[0]), hangingUpstream(t, &backupArrivals[1]), hangingUpstream(t, &backupArrivals[2])}
	send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC, upstreams(t, 4, refusalReply{http.StatusOK, jsonRPCInternalError}, &primaryHits), backups)

	started := time.Now()
	send()
	elapsed := time.Since(started)

	require.Equal(t, int64(4), primaryHits.Load(), "the four primaries")
	asked := -1
	for i := range backupArrivals {
		switch backupArrivals[i].Load() {
		case 0:
		case 1:
			require.Equal(t, -1, asked, "one deciding attempt, and no hedge beside it")
			asked = i
		default:
			t.Fatalf("backup %d was asked %d times", i, backupArrivals[i].Load())
		}
	}
	require.NotEqual(t, -1, asked, "the deciding attempt went to a backup")
	require.Less(t, elapsed, 10*time.Second, "the read ends within the deciding attempt's own budget")

	// The silent backup's attempt ends on its own budget, around when the read does. Wait for it to
	// count the backup's silence, so no relay of this test is still running when it returns.
	askedBackup := endpoints[4+asked]
	require.Eventually(t, func() bool { return !askedBackup.IsEnabled() }, 10*time.Second, 10*time.Millisecond,
		"the backup asked is counted for its silence")
	for i, backup := range endpoints[4:] {
		if i != asked {
			require.True(t, backup.IsEnabled(), "backup %d was not asked", i)
			require.Zero(t, backup.ConnectionRefusals, "backup %d was not asked and is not counted", i)
		}
	}
	for i, primary := range endpoints[:4] {
		require.True(t, primary.IsEnabled(), "primary %d", i)
		require.Zero(t, primary.ConnectionRefusals, "primary %d: nothing answered, so its held fault is not counted", i)
	}
}

// TestRead_ADecidingAttemptPastFivePrimariesThatFailsAlikeCountsNothing: five primaries and two
// backups answer every read with the same error document. Each read asks four primaries, then makes
// one deciding attempt, to a backup, and counts no provider.
func TestRead_ADecidingAttemptPastFivePrimariesThatFailsAlikeCountsNothing(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	var jsonRPC failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceJsonRPC {
			jsonRPC = iface
		}
	}
	benchAfter(t, threshold)
	fault := refusalReply{http.StatusOK, jsonRPCInternalError}
	var primaryHits, backupHits atomic.Int64
	send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC, upstreams(t, 5, fault, &primaryHits), upstreams(t, 2, fault, &backupHits))
	for reads := int64(1); reads <= 2*threshold; reads++ {
		send()
		require.Equal(t, 4*reads, primaryHits.Load(), "read %d: four primaries, as many as the retry limit lets a read try", reads)
		require.Equal(t, reads, backupHits.Load(), "read %d: one deciding attempt, to a backup", reads)
	}
	for i, endpoint := range endpoints {
		require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
		require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
	}
}
