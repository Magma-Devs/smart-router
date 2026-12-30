package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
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
		urls = append(urls, countingReplyUpstream(t, reply, hits))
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
			// A window with room for -race, so no hedge goes out while a reply is still being read:
			// the count below is of retries and the deciding attempt only.
			iface := read.iface
			iface.headers = map[string]string{common.RELAY_TIMEOUT_HEADER_NAME: decidingAttemptWindow.String()}
			var hits atomic.Int64
			send, endpoints := startFailedReplyRouterWithTiers(t, iface,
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

// silentUpstream accepts every request and never answers it. arrivals counts the requests, and
// cutOff the ones whose caller gave up on them.
func silentUpstream(t *testing.T, arrivals, cutOff *atomic.Int32) string {
	t.Helper()
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		arrivals.Add(1)
		// The server notices a caller that gave up only once the request's body is read.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
			cutOff.Add(1)
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); upstream.Close() })
	return upstream.URL
}

// decidingAttemptWindow is the attempt window the reads of the deciding-attempt tests ask for. It
// leaves room for -race: a read's four primaries fail within one window, so no hedge goes out before
// the retry limit and a backup's first request is the read's deciding attempt. A hedge still out at
// the limit is waited for, so a read that hedged is not answered at the window.
const decidingAttemptWindow = time.Second

// decidingAttemptWindowBound is how long a read whose deciding attempt meets a silent provider may
// take: the attempts before it, which fail within one attempt window, then the deciding attempt's own.
const decidingAttemptWindowBound = 2 * decidingAttemptWindow

// decidingAttemptReadInterface is the JSON-RPC read interface, its requests asking for the
// decidingAttemptWindow.
func decidingAttemptReadInterface() failedReplyInterface {
	iface := jsonRPCReadInterface()
	iface.headers = map[string]string{common.RELAY_TIMEOUT_HEADER_NAME: decidingAttemptWindow.String()}
	return iface
}

// withProcessingBudget sets the processing budget of the requests a test sends, well above the
// attempt window, so a read held for its budget shows.
func withProcessingBudget(t *testing.T, budget time.Duration) {
	t.Helper()
	original := common.DefaultTimeout
	common.DefaultTimeout = budget
	t.Cleanup(func() { common.DefaultTimeout = original })
}

// TestRead_TheDecidingAttemptIsTheOnlyCallPastTheLimit: four primaries fault and every backup is
// silent. The deciding attempt goes to one backup; no hedge goes out beside it, and one attempt
// window later the read answers its client with the primaries' error, after five calls. The
// deciding attempt runs on to its own budget, and the silent backup takes the strike any attempt
// that runs out of budget takes. Nothing answered, so the primaries are not counted.
func TestRead_TheDecidingAttemptIsTheOnlyCallPastTheLimit(t *testing.T) {
	rand.InitRandomSeed()
	withProcessingBudget(t, 3*decidingAttemptWindow)
	benchAfter(t, 1)
	jsonRPC := decidingAttemptReadInterface()
	var primaryHits atomic.Int64
	var backupArrivals, backupsGaveUp atomic.Int32
	backups := []string{silentUpstream(t, &backupArrivals, &backupsGaveUp), silentUpstream(t, &backupArrivals, &backupsGaveUp), silentUpstream(t, &backupArrivals, &backupsGaveUp)}
	send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC, upstreams(t, 4, refusalReply{http.StatusOK, jsonRPCInternalError}, &primaryHits), backups)
	relayEnds := captureRelayEnds(t)

	started := time.Now()
	clientRead := send()
	elapsed := time.Since(started)

	require.Less(t, elapsed, decidingAttemptWindowBound, "the client is answered one attempt window after the deciding attempt")
	require.Equal(t, relaycore.StopReasonDecidingAttemptUnanswered, relayEndStopReason(t, relayEnds, clientRead),
		"the read stopped for its deciding attempt's window, not for running out of its budget")
	require.Contains(t, clientRead.body, `"code":-32603`, "nothing answered, so the caller gets the primaries' error")
	require.Equal(t, int64(4), primaryHits.Load(), "the four primaries")
	require.Equal(t, int32(1), backupArrivals.Load(), "one deciding attempt, and no hedge beside it")

	// The deciding attempt ends on its own budget, after the read: wait for it, so no relay of
	// this test is still running when it returns.
	require.Eventually(t, func() bool { return backupsGaveUp.Load() == 1 }, 10*time.Second, 10*time.Millisecond,
		"the deciding attempt runs to its own budget")
	asked := -1
	require.Eventually(t, func() bool {
		for i, backup := range endpoints[4:] {
			if !backup.IsEnabled() {
				asked = i
				return true
			}
		}
		return false
	}, 10*time.Second, 10*time.Millisecond, "the backup asked is counted for running out of budget")
	require.Equal(t, int32(1), backupArrivals.Load(), "still one deciding attempt")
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

// TestRead_ALateDecidingAnswerCountsTheHeldFaults: four primaries fault and the backup answers, but
// later than one attempt window. Each read's client gets the primaries' error at the window; the
// deciding attempt goes on, the backup's answer comes, and it counts the primaries' held faults. Once
// the primaries are benched at --bench-after, the reads go to the backup and get its answer.
func TestRead_ALateDecidingAnswerCountsTheHeldFaults(t *testing.T) {
	rand.InitRandomSeed()
	withProcessingBudget(t, 5*time.Second)
	const threshold = 3
	benchAfter(t, threshold)
	jsonRPC := decidingAttemptReadInterface()
	answer := `{"jsonrpc":"2.0","id":77,"result":"0x10"}`
	// Later than a read is answered at the window, and within the deciding attempt's budget.
	const late = decidingAttemptWindowBound + 500*time.Millisecond
	var primaryHits, backupHits atomic.Int64
	send, endpoints, server := startFailedReplyRouterWithServer(t, jsonRPC,
		upstreams(t, 4, refusalReply{http.StatusOK, jsonRPCInternalError}, &primaryHits),
		[]string{delayedReplyUpstream(t, late, refusalReply{http.StatusOK, answer}, &backupHits)})
	primaries := endpoints[:4]
	benched := func() bool {
		for _, primary := range primaries {
			if primary.IsEnabled() {
				return false
			}
		}
		return true
	}

	for read := int64(1); read <= threshold; read++ {
		started := time.Now()
		clientRead := send()
		require.Less(t, time.Since(started), decidingAttemptWindowBound, "read %d: the client is answered at the window", read)
		require.Contains(t, clientRead.body, `"code":-32603`, "read %d: the client gets the primaries' error, not the late answer", read)
		require.Eventually(t, func() bool { return backupHits.Load() == read }, 5*time.Second, 10*time.Millisecond,
			"read %d: the deciding attempt's answer comes late", read)
		waitForDecidingAttempts(t, server)
		if read < threshold {
			for i, primary := range primaries {
				require.True(t, primary.IsEnabled(), "read %d: primary %d is not benched before --bench-after", read, i)
			}
		}
	}
	// Nothing but the late answers counts the primaries: each read's client got their error.
	require.Eventually(t, benched, 5*time.Second, 10*time.Millisecond, "the late answers count the held faults: every primary is benched at --bench-after")

	clientRead := send()
	require.JSONEq(t, answer, clientRead.body, "with the primaries benched, the read gets the backup's answer")
	require.Zero(t, endpoints[4].ConnectionRefusals, "the backup is not counted")
}

// TestRead_ASilentBackupIsBenchedByItsDecidingAttempts: four primaries fault and the backup never
// answers. Each read answers its client at the window; each deciding attempt runs out of its budget
// and counts against the backup, which is benched at --bench-after. The primaries are never counted.
func TestRead_ASilentBackupIsBenchedByItsDecidingAttempts(t *testing.T) {
	rand.InitRandomSeed()
	withProcessingBudget(t, 3*decidingAttemptWindow)
	const threshold = 2
	benchAfter(t, threshold)
	jsonRPC := decidingAttemptReadInterface()
	var primaryHits atomic.Int64
	var backupArrivals, backupGaveUp atomic.Int32
	send, endpoints, server := startFailedReplyRouterWithServer(t, jsonRPC,
		upstreams(t, 4, refusalReply{http.StatusOK, jsonRPCInternalError}, &primaryHits),
		[]string{silentUpstream(t, &backupArrivals, &backupGaveUp)})
	backup := endpoints[4]
	for read := int32(1); read <= threshold; read++ {
		started := time.Now()
		send()
		require.Less(t, time.Since(started), decidingAttemptWindowBound, "read %d: the client is answered at the window", read)
		require.Eventually(t, func() bool { return backupGaveUp.Load() == read }, 10*time.Second, 10*time.Millisecond,
			"read %d: the deciding attempt runs to its budget", read)
		waitForDecidingAttempts(t, server)
	}
	require.Eventually(t, func() bool { return !backup.IsEnabled() }, 5*time.Second, 10*time.Millisecond,
		"the silent backup is benched at --bench-after")
	for i, primary := range endpoints[:4] {
		require.Zero(t, primary.ConnectionRefusals, "primary %d: nothing answered, so its held fault is not counted", i)
	}
}

// TestRead_NoReadWaitsLongerThanTheDecidingAttemptsWindow: four primaries fault, one backup answers
// at once and one answers the same error document as the primaries, but later than one attempt
// window. Each read's deciding attempt goes to one of the two. When it reaches the first, the read is
// answered; when it reaches the slow one, the read answers its client at the window, and the
// deciding attempt fails alike after the read, which counts nothing. No read waits for its whole
// budget. (A backup that never answers is TestRead_ASilentBackupIsBenchedByItsDecidingAttempts.)
func TestRead_NoReadWaitsLongerThanTheDecidingAttemptsWindow(t *testing.T) {
	rand.InitRandomSeed()
	withProcessingBudget(t, 4*decidingAttemptWindow)
	jsonRPC := decidingAttemptReadInterface()
	fault := refusalReply{http.StatusOK, jsonRPCInternalError}
	// Later than a read is answered at the window, and within the deciding attempt's budget.
	const slow = decidingAttemptWindowBound + 500*time.Millisecond
	var primaryHits, answered, slowFailures atomic.Int64
	send, _ := startFailedReplyRouterWithTiers(t, jsonRPC,
		upstreams(t, 4, fault, &primaryHits),
		[]string{delayedReplyUpstream(t, slow, fault, &slowFailures), countingReplyUpstream(t, refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":77,"result":"0x10"}`}, &answered)})
	const reads = 8
	for read := 1; read <= reads; read++ {
		started := time.Now()
		send()
		require.Less(t, time.Since(started), decidingAttemptWindowBound, "read %d", read)
	}
	require.Equal(t, int64(4*reads), primaryHits.Load(), "every read asks the four primaries")
	require.Eventually(t, func() bool { return answered.Load()+slowFailures.Load() == reads }, 10*time.Second, 10*time.Millisecond,
		"every read makes one deciding attempt, and the slow backup's go on until it answers")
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
	// A window with room for -race, so no hedge reaches a fifth primary before the retry limit.
	jsonRPC.headers = map[string]string{common.RELAY_TIMEOUT_HEADER_NAME: decidingAttemptWindow.String()}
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

// jsonRPCReadInterface is the JSON-RPC listener of failedReplyInterfaces.
func jsonRPCReadInterface() failedReplyInterface {
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceJsonRPC {
			return iface
		}
	}
	return failedReplyInterface{}
}

// delayedReplyUpstream answers every request with reply after delay, and counts the requests it answered
// in hits. Its JSON-RPC replies carry the ids the router sent (newIDEchoingServer), as a node's do.
func delayedReplyUpstream(t *testing.T, delay time.Duration, reply refusalReply, hits *atomic.Int64) string {
	t.Helper()
	upstream := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(reply.body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// TestRead_OnlyTheDecidingAttemptOutlivesTheRead: an attempt that is not a deciding attempt ends with
// its read, as before. Here the primary is silent, a hedge to the backup answers, and the primary's
// attempt is cut off as soon as the read has its answer, long before its own budget.
func TestRead_OnlyTheDecidingAttemptOutlivesTheRead(t *testing.T) {
	rand.InitRandomSeed()
	withProcessingBudget(t, 5*time.Second)
	jsonRPC := jsonRPCReadInterface()
	answer := `{"jsonrpc":"2.0","id":77,"result":"0x10"}`
	var silentArrivals, silentCutOff atomic.Int32
	var answered atomic.Int64
	send, _ := startFailedReplyRouterWithTiers(t, jsonRPC,
		[]string{silentUpstream(t, &silentArrivals, &silentCutOff)},
		[]string{countingReplyUpstream(t, refusalReply{http.StatusOK, answer}, &answered)})

	clientRead := send()
	answeredAt := time.Now()
	require.JSONEq(t, answer, clientRead.body, "the hedge to the backup answers")
	require.Equal(t, int32(1), silentArrivals.Load())
	require.Eventually(t, func() bool { return silentCutOff.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Less(t, time.Since(answeredAt), time.Second, "the silent primary's attempt is cut off with the read, not at its 5 s budget")
}

// TestRead_AnAttemptStillOutIsWaitedForAtTheLimit: a read at its retry limit with an attempt still out
// waits for that attempt, as it did before there was a deciding attempt, and makes no deciding attempt
// while it is out. The only primary answers after four attempt windows, and every backup answers with
// the same error document. The client gets the primary's answer, not the backups' error one attempt
// window after the limit, and that answer counts each backup's held fault. In the first case no
// provider is left to ask at the limit; in the second one backup is.
func TestRead_AnAttemptStillOutIsWaitedForAtTheLimit(t *testing.T) {
	rand.InitRandomSeed()
	withProcessingBudget(t, 5*time.Second)
	benchAfter(t, 100)
	jsonRPC := jsonRPCReadInterface()
	fault := refusalReply{http.StatusOK, jsonRPCInternalError}
	answer := `{"jsonrpc":"2.0","id":77,"result":"0x10"}`
	for _, tc := range []struct {
		name    string
		backups int
	}{
		{"no provider left to ask", 4},
		{"one backup left to ask", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var primaryAnswers, backupHits atomic.Int64
			send, endpoints := startFailedReplyRouterWithTiers(t, jsonRPC,
				[]string{delayedReplyUpstream(t, 4*failedReplyRelayTimeout, refusalReply{http.StatusOK, answer}, &primaryAnswers)},
				upstreams(t, tc.backups, fault, &backupHits))
			relayEnds := captureRelayEnds(t)

			clientRead := send()
			require.JSONEq(t, answer, clientRead.body, "the primary still out answers the read")
			require.Equal(t, "Success", relayEndStopReason(t, relayEnds, clientRead))
			require.Equal(t, int64(1), primaryAnswers.Load())
			require.Equal(t, int64(tc.backups), backupHits.Load(), "each backup is asked once")
			for i, backup := range endpoints[1:] {
				require.Equal(t, uint64(1), backup.ConnectionRefusals, "backup %d: the primary's answer counts its held fault", i)
			}
		})
	}
}

// waitForDecidingAttempts waits until no read's deciding attempt is running on server, so the next
// read can make its own.
func waitForDecidingAttempts(t *testing.T, server *RPCSmartRouterServer) {
	t.Helper()
	require.Eventually(t, func() bool { return len(server.decidingSlots.busyProviders()) == 0 }, 10*time.Second, 5*time.Millisecond,
		"a deciding attempt is still running")
}

// TestRead_OneDecidingAttemptAtATimePerProvider: four primaries fault and the backup never answers.
// The first read's deciding attempt runs on at the backup to its budget. While it does, no other
// read sends the backup a deciding attempt: they end at the retry limit, as they did before there
// was one, and the router's goroutines stay flat.
func TestRead_OneDecidingAttemptAtATimePerProvider(t *testing.T) {
	rand.InitRandomSeed()
	// A budget with room for -race: the 30 reads end while the first read's deciding attempt still
	// runs on.
	const budget = 12 * time.Second
	withProcessingBudget(t, budget)
	benchAfter(t, 1)
	jsonRPC := decidingAttemptReadInterface()
	var primaryHits atomic.Int64
	var backupArrivals, backupGaveUp atomic.Int32
	send, endpoints, server := startFailedReplyRouterWithServer(t, jsonRPC,
		upstreams(t, 4, refusalReply{http.StatusOK, jsonRPCInternalError}, &primaryHits),
		[]string{silentUpstream(t, &backupArrivals, &backupGaveUp)})
	relayEnds := captureRelayEnds(t)

	send()
	require.Equal(t, int32(1), backupArrivals.Load(), "the first read's deciding attempt")
	goroutinesAfterFirst := runtime.NumGoroutine()

	const more = 30
	for read := 1; read <= more; read++ {
		clientRead := send()
		require.Equal(t, "ErrorToleranceExceeded", relayEndStopReason(t, relayEnds, clientRead),
			"read %d: the backup is running a deciding attempt, so the read ends at the retry limit", read)
	}
	require.Zero(t, backupGaveUp.Load(), "the reads ran while the first deciding attempt did")
	require.NotEmpty(t, server.decidingSlots.busyProviders(), "the first deciding attempt still holds the backup")
	require.Equal(t, int32(1), backupArrivals.Load(), "one deciding attempt at the backup at a time")
	require.Less(t, runtime.NumGoroutine()-goroutinesAfterFirst, 20, "no attempt piles up behind it")
	require.Equal(t, int64(4*(more+1)), primaryHits.Load())

	// The deciding attempt ends on its budget and counts against the backup; its slot is free again.
	require.Eventually(t, func() bool { return !endpoints[4].IsEnabled() }, budget+2*time.Second, 10*time.Millisecond,
		"the backup is counted for running out of budget")
	require.Equal(t, int32(1), backupGaveUp.Load())
	waitForDecidingAttempts(t, server)
}

// TestDecidingDispatchMark: the mark rides on the deciding attempt's own dispatch, not on its
// request: a context the mark was not added to does not carry it.
func TestDecidingDispatchMark(t *testing.T) {
	request := withReadFaultHolder(context.Background())
	require.False(t, isDecidingDispatch(request))
	require.True(t, isDecidingDispatch(withDecidingDispatch(request)))
	require.False(t, isDecidingDispatch(request), "the request's own context is unmarked")
}

// TestDecidingAttemptSlots: one slot per provider, free again once released.
func TestDecidingAttemptSlots(t *testing.T) {
	var slots decidingAttemptSlots
	require.True(t, slots.take("a"))
	require.False(t, slots.take("a"), "one deciding attempt per provider")
	require.True(t, slots.take("b"), "another provider has its own")
	require.ElementsMatch(t, []string{"a", "b"}, slots.busyProviders())
	slots.release("a")
	require.True(t, slots.take("a"))
}

// TestDecidingAttemptGate_LeavesBusyProvidersOut: a provider running another read's deciding attempt
// is not offered to this read's: Aim sets it aside for the request, and when every provider left is
// busy, the gate does not open.
func TestDecidingAttemptGate_LeavesBusyProvidersOut(t *testing.T) {
	rand.InitRandomSeed()
	jsonRPC := jsonRPCReadInterface()
	var hits atomic.Int64
	fault := refusalReply{http.StatusOK, jsonRPCInternalError}
	_, _, server := startFailedReplyRouterWithServer(t, jsonRPC, upstreams(t, 4, fault, &hits), upstreams(t, 2, fault, &hits))
	const busyBackup, freeBackup = "upstream-5", "upstream-6"

	newGate := func() (*readDecidingAttemptGate, *routersession.UsedProviders) {
		ctx := withReadFaultHolder(context.Background())
		protocolMessage := refusalTestProtocolMessage(t, ctx, server.chainParser, []byte(jsonRPC.body))
		used := routersession.NewUsedProviders(protocolMessage)
		for _, primary := range []string{"upstream-1", "upstream-2", "upstream-3", "upstream-4"} {
			used.AddUnwantedAddresses(primary, routersession.NewRouterKeyFromExtensions(protocolMessage.GetExtensions()))
		}
		readFaultHolderOf(ctx).hold("upstream-1", func() {})
		return server.newReadDecidingAttemptGate(ctx, protocolMessage, used), used
	}

	require.True(t, server.decidingSlots.take(busyBackup))
	gate, used := newGate()
	require.True(t, gate.Open(), "the free backup can take the deciding attempt")
	gate.Aim()
	require.Contains(t, used.AllUnwantedAddresses(), busyBackup, "the busy backup is set aside")
	require.NotContains(t, used.AllUnwantedAddresses(), freeBackup)

	require.True(t, server.decidingSlots.take(freeBackup))
	gate, _ = newGate()
	require.False(t, gate.Open(), "every provider left is running a deciding attempt")
	server.decidingSlots.release(busyBackup)
	server.decidingSlots.release(freeBackup)
	gate, _ = newGate()
	require.True(t, gate.Open(), "free again once released")
}

// TestDecidingAttemptGate_ABlockedBackupIsNotReached: a backup the request blocks
// (router-providers-block) was never asked, so a read that has asked primaries only still sends its
// deciding attempt to the backup tier: the primary not yet asked is set aside, and the backup the
// request does not block is not.
func TestDecidingAttemptGate_ABlockedBackupIsNotReached(t *testing.T) {
	rand.InitRandomSeed()
	jsonRPC := jsonRPCReadInterface()
	var hits atomic.Int64
	fault := refusalReply{http.StatusOK, jsonRPCInternalError}
	_, _, server := startFailedReplyRouterWithServer(t, jsonRPC, upstreams(t, 5, fault, &hits), upstreams(t, 2, fault, &hits))
	const untriedPrimary, blockedBackup, freeBackup = "upstream-5", "upstream-6", "upstream-7"

	ctx := withReadFaultHolder(context.Background())
	body := []byte(jsonRPC.body)
	protocolMessage := chainlib.NewProtocolMessage(parseRefusalTestRequestBody(t, server.chainParser, body),
		map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: blockedBackup},
		refusalTestProtocolMessage(t, ctx, server.chainParser, body).RelayPrivateData(), "dapp", "1.2.3.4")
	used := routersession.NewUsedProviders(protocolMessage)
	for _, primary := range []string{"upstream-1", "upstream-2", "upstream-3", "upstream-4"} {
		used.AddUnwantedAddresses(primary, routersession.NewRouterKeyFromExtensions(protocolMessage.GetExtensions()))
	}
	readFaultHolderOf(ctx).hold("upstream-1", func() {})
	gate := server.newReadDecidingAttemptGate(ctx, protocolMessage, used)

	require.True(t, gate.Open())
	gate.Aim()
	require.Contains(t, used.AllUnwantedAddresses(), untriedPrimary, "only primaries were asked: the one not yet asked is set aside")
	require.NotContains(t, used.AllUnwantedAddresses(), freeBackup, "the backup the request does not block takes the deciding attempt")
}

// TestRead_ARESTReadsUnfollowedRedirectOrPageMakesItsDecidingAttempt: every attempt of a REST read
// meets a fault the read's readFaultHolder holds outside an error document, over four primaries, and
// a backup answers. The faults are a redirect the REST sender does not follow (to another site), and,
// on a chain that declared plain_text, a 2xx that is not the node's answer (an HTML page). Each is
// held through holdReadFault, so the read makes its deciding attempt: the backup is asked exactly
// once per read, past the four primaries, and its answer counts every primary's held fault, which
// benches the primaries at --bench-after. Then the reads go to the backup.
func TestRead_ARESTReadsUnfollowedRedirectOrPageMakesItsDecidingAttempt(t *testing.T) {
	rand.InitRandomSeed()
	original := relaycore.RelayRetryLimit
	relaycore.RelayRetryLimit = relaycore.DefaultRelayRetryLimit
	t.Cleanup(func() { relaycore.RelayRetryLimit = original })
	const threshold, primaries = 3, 4
	const answer = `{"block":{"header":{"height":"17"}}}`
	var rest failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceRest {
			rest = iface
		}
	}
	// A window with room for -race, so no hedge reaches the backup before the retry limit.
	rest.headers = map[string]string{common.RELAY_TIMEOUT_HEADER_NAME: decidingAttemptWindow.String()}

	// target answers every request. A redirect to it under another hostname leaves the url's own
	// site, so the REST sender does not follow it.
	var targetHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(target.Close)
	offSite := strings.Replace(target.URL, "127.0.0.1", "localhost", 1)

	for _, tc := range []struct {
		name      string
		plainText bool // the chain declares plain_text
		primary   http.HandlerFunc
	}{
		{"a redirect the REST sender does not follow", false, func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, offSite+r.URL.Path, http.StatusFound)
		}},
		{"a 2xx that is not the node's answer", true, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<!DOCTYPE html><html><title>Just a moment...</title></html>"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, threshold)
			if tc.plainText {
				common.RegisterChainPlainText(rest.chainID, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: []string{}}, true)
				t.Cleanup(func() { common.RegisterChainPlainText(rest.chainID, nil, false) })
			}
			var primaryHits, backupHits atomic.Int64
			primaryURLs := make([]string, 0, primaries)
			for range primaries {
				upstream := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					primaryHits.Add(1)
					tc.primary(w, r)
				}))
				t.Cleanup(upstream.Close)
				primaryURLs = append(primaryURLs, upstream.URL)
			}
			send, endpoints := startFailedReplyRouterWithTiers(t, rest, primaryURLs,
				upstreams(t, 1, refusalReply{http.StatusOK, answer}, &backupHits))
			for reads := 1; reads <= threshold; reads++ {
				clientRead := send()
				require.Equal(t, int64(primaries*reads), primaryHits.Load(), "read %d: every primary is asked", reads)
				require.Equal(t, int64(reads), backupHits.Load(), "read %d: one deciding attempt, to the backup", reads)
				require.Equal(t, http.StatusOK, clientRead.status, "read %d: the caller gets the backup's answer: %s", reads, clientRead.body)
				require.JSONEq(t, answer, clientRead.body, "read %d", reads)
				for i, primary := range endpoints[:primaries] {
					require.Equal(t, uint64(reads), primary.ConnectionRefusals, "read %d: primary %d is counted once the backup answers", reads, i)
					require.Equal(t, reads < threshold, primary.IsEnabled(), "read %d: primary %d is benched at --bench-after", reads, i)
				}
				require.Zero(t, endpoints[primaries].ConnectionRefusals, "read %d: the backup is not counted", reads)
			}
			clientRead := send()
			require.Equal(t, http.StatusOK, clientRead.status)
			require.Equal(t, int64(primaries*threshold), primaryHits.Load(), "with every primary benched, the read goes to the backup")
			require.Equal(t, int64(threshold+1), backupHits.Load())
			require.Zero(t, targetHits.Load(), "the place a redirect points to is never asked")
		})
	}
}

// TestRead_AnUnlistedBroadcastMakesNoDecidingAttempt: a broadcast the spec does not list (a POST to
// Cosmos SDK's broadcast path on a chain whose spec leaves it out) is relayed and retried as a read,
// over four primaries, and a backup would accept it. Every primary meets a fault that is held: a
// redirect the REST sender does not follow, or a JSON error body. The broadcast is no read
// (RestMessage.IsRead), so it makes no deciding attempt: its transaction goes to the four primaries
// only. A read that meets the same faults makes its deciding attempt, to the backup.
func TestRead_AnUnlistedBroadcastMakesNoDecidingAttempt(t *testing.T) {
	rand.InitRandomSeed()
	original := relaycore.RelayRetryLimit
	relaycore.RelayRetryLimit = relaycore.DefaultRelayRetryLimit
	t.Cleanup(func() { relaycore.RelayRetryLimit = original })
	const primaries = 4
	const accepted = `{"tx_response":{"height":"0","txhash":"5C504ED4","code":0,"raw_log":"[]"}}`
	var read failedReplyInterface
	for _, iface := range failedReplyInterfaces() {
		if iface.apiInterface == spectypes.APIInterfaceRest {
			read = iface
		}
	}
	// A window with room for -race, so no hedge reaches the backup before the retry limit.
	read.headers = map[string]string{common.RELAY_TIMEOUT_HEADER_NAME: decidingAttemptWindow.String()}
	broadcast := read
	broadcast.parser = cosmosHubWithoutBroadcastParser
	broadcast.method, broadcast.path, broadcast.body = http.MethodPost, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`

	// target answers every request. A redirect to it under another hostname leaves the url's own
	// site, so the REST sender does not follow it.
	var targetHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		_, _ = w.Write([]byte(accepted))
	}))
	t.Cleanup(target.Close)
	offSite := strings.Replace(target.URL, "127.0.0.1", "localhost", 1)

	for _, request := range []struct {
		name     string
		iface    failedReplyInterface
		deciding bool
	}{
		{"an unlisted broadcast", broadcast, false},
		{"a read", read, true},
	} {
		for _, tc := range []struct {
			name    string
			primary http.HandlerFunc
		}{
			{"a redirect the REST sender does not follow", func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, offSite+r.URL.Path, http.StatusFound)
			}},
			{"a JSON error body", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"code":13,"message":"internal error","details":[]}`))
			}},
		} {
			t.Run(request.name+"/"+tc.name, func(t *testing.T) {
				var primaryHits, backupHits atomic.Int64
				primaryURLs := make([]string, 0, primaries)
				for range primaries {
					upstream := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						primaryHits.Add(1)
						tc.primary(w, r)
					}))
					t.Cleanup(upstream.Close)
					primaryURLs = append(primaryURLs, upstream.URL)
				}
				send, _ := startFailedReplyRouterWithTiers(t, request.iface, primaryURLs,
					upstreams(t, 1, refusalReply{http.StatusOK, accepted}, &backupHits))
				clientRead := send()
				require.Equal(t, int64(primaries), primaryHits.Load(), "every primary is asked")
				if !request.deciding {
					require.Zero(t, backupHits.Load(), "no deciding attempt: the transaction goes to no provider past the retry budget")
					require.NotEqual(t, http.StatusOK, clientRead.status, "the client gets the primaries' failure: %s", clientRead.body)
				} else {
					require.Equal(t, int64(1), backupHits.Load(), "one deciding attempt, to the backup")
					require.Equal(t, http.StatusOK, clientRead.status, "the caller gets the backup's answer: %s", clientRead.body)
				}
				require.Zero(t, targetHits.Load(), "the place a redirect points to is never asked")
			})
		}
	}
}
