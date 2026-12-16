package endpointstate

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// A tracker start that fails for want of a gRPC method definition repeats for as long as its url is
// held for it (MAG-5134): the url's height is unknown, not the url down. The retry is logged at warn
// once, on the first failed attempt, and at debug after; any other failure keeps a warn per attempt.
func TestEndpointMonitor_AStartWithoutAMethodDefinitionIsLoggedOnce(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failure   error
		wantWarns int
	}{
		{"no method definition: one warn", fmt.Errorf("fetch latest block: %w", routersession.ErrNoMethodDescriptor), 1},
		{"any other failure: a warn per attempt", fmt.Errorf("fetch latest block: connection refused"), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			utils.EnableDebugLogBuffer(10000)
			t.Cleanup(utils.DisableDebugLogBuffer)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			manager := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{ChainID: "GRPCHELD", ApiInterface: "grpc", AverageBlockTime: 6 * time.Second, BlocksToSave: 10})
			require.NotNil(t, manager)
			defer manager.Stop()
			manager.retryMinDelay = time.Millisecond
			manager.retryMaxDelay = 2 * time.Millisecond

			endpointURL := "grpc://held:443"
			tracker := &retryingDummyChainTracker{DummyChainTracker: &chaintracker.DummyChainTracker{}, started: make(chan struct{}), failure: tc.failure}
			tracker.failuresRemaining.Store(3)
			manager.mu.Lock()
			manager.trackers[endpointURL] = tracker
			manager.trackerStates[endpointURL] = EndpointChainTrackerNoBlockYet
			manager.mu.Unlock()
			manager.startTrackerWithRetry(tracker, ctx, endpointURL)

			warns, debugs := 0, 0
			for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 10000) {
				line := string(record)
				if !strings.Contains(line, "ChainTracker startup failed; retrying") {
					continue
				}
				switch {
				case strings.Contains(line, `"level":"warn"`):
					warns++
				case strings.Contains(line, `"level":"debug"`):
					debugs++
				}
			}
			require.Equal(t, tc.wantWarns, warns, "warn lines")
			require.Equal(t, 3-tc.wantWarns, debugs, "debug lines")
		})
	}
}
