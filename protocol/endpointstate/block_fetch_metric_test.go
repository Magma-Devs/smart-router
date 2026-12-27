package endpointstate

// rpc_endpoint_fetch_block_{success,fails}: the outcome of each block-by-number fetch a tracker
// makes. Fork detection (--enable-fork-detection) is the only caller; a failed fetch fails the poll
// cycle without reaching the latest-block fetch's OnFetchError, so no other counter sees it.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

type blockFetchRecorder struct {
	mu       sync.Mutex
	outcomes []bool
}

func (r *blockFetchRecorder) record(success bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outcomes = append(r.outcomes, success)
}

func (r *blockFetchRecorder) counts() (successes, failures int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ok := range r.outcomes {
		if ok {
			successes++
		} else {
			failures++
		}
	}
	return successes, failures
}

// One outcome per fetch: a hash is a success, an error answer a failure, and a fetch the poller
// refuses before asking (a negative block) is no fetch.
func TestFetchBlockHashByNum_ReportsEachFetchOutcome(t *testing.T) {
	cases := []struct {
		name          string
		body          string
		block         int64
		wantSuccesses int
		wantFailures  int
	}{
		{"hash", `{"jsonrpc":"2.0","id":1,"result":{"number":"0x64","hash":"0x5b1c0f1a2e3d4c5b6a79881726354453627180919a8b7c6d5e4f3a2b1c0d9e8f"}}`, 100, 1, 0},
		{"error answer", `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`, 100, 0, 1},
		{"rate limited", rateLimitReplyBody, 100, 0, 1},
		{"negative block", `{}`, -1, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			poller := newReplyingETHPoller(t, tc.body)
			recorder := &blockFetchRecorder{}
			poller.onBlockFetch = recorder.record

			_, err := poller.FetchBlockHashByNum(context.Background(), tc.block)
			require.Equal(t, tc.wantSuccesses == 1, err == nil, "err=%v", err)

			successes, failures := recorder.counts()
			require.Equal(t, tc.wantSuccesses, successes)
			require.Equal(t, tc.wantFailures, failures)
		})
	}
}

// The monitor hands each tracker's fetch outcomes to OnBlockFetch with the endpoint's url, and only
// with fork detection on: off, the tracker asks for no block by number and the series stay absent.
func TestOnBlockFetch_OnlyWithForkDetection(t *testing.T) {
	ensureRandSeeded()

	run := func(t *testing.T, enableForkDetection bool) (urls map[string]int, requests int) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var mu sync.Mutex
		urls = map[string]int{}
		m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
			ChainParser:         newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC),
			ChainID:             "ETH1",
			ApiInterface:        spectypes.APIInterfaceJsonRPC,
			AverageBlockTime:    100 * time.Millisecond,
			BlocksToSave:        1,
			EnableForkDetection: enableForkDetection,
			OnBlockFetch: func(endpointURL string, _ bool) {
				mu.Lock()
				defer mu.Unlock()
				urls[endpointURL]++
			},
			OnTrackerRequest: func(_, kind string, _ error) {
				mu.Lock()
				defer mu.Unlock()
				if kind == "block_hash" {
					requests++
				}
			},
		})
		require.NotNil(t, m)

		url := "http://eth-ep:8545"
		_, err := m.GetOrCreateTracker("", &routersession.Endpoint{NetworkAddress: url, Enabled: true}, &mockDirectRPCConnection{url: url})
		require.NoError(t, err)
		time.Sleep(600 * time.Millisecond)
		m.Stop()

		mu.Lock()
		defer mu.Unlock()
		out := map[string]int{}
		for k, v := range urls {
			out[k] = v
		}
		return out, requests
	}

	on, onRequests := run(t, true)
	require.Positive(t, on["http://eth-ep:8545"], "fork detection asks for blocks by number, and each fetch is reported")
	require.Len(t, on, 1, "reported under the endpoint's url only")
	// One outcome per block-hash request on a chain that does not retry a skipped slot. The request
	// is counted as it goes out and the outcome when it returns, so a fetch in flight when the
	// monitor stops may have the first without the second.
	outcomes := on["http://eth-ep:8545"]
	require.LessOrEqual(t, outcomes, onRequests)
	require.LessOrEqual(t, onRequests-outcomes, 1, "requests %d, outcomes %d", onRequests, outcomes)

	off, offRequests := run(t, false)
	require.Empty(t, off, "no fork detection, no block fetch")
	require.Zero(t, offRequests)
}
