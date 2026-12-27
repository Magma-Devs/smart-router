package endpointstate

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// OnPollOutcome feeds the router's refusal path (MAG-6269): a refused poll is a refusal of the
// router, and a clean one answers the url's open refusals. Driven through a REAL tracker built by
// GetOrCreateTracker, so the callback is the one the router's polls fire.

// errPollRefusedForTest is the error refusingPollConn fails with: the test checks the hook gets the
// poll's own error, which is what the refusal path reads the status from.
var errPollRefusedForTest = errors.New("poll refused for the test")

// refusingPollConn is pollNowConn that fails with errPollRefusedForTest while refuse is set.
type refusingPollConn struct {
	*pollNowConn
	refuse atomic.Bool
}

func (c *refusingPollConn) SendRequest(ctx context.Context, data []byte, headers map[string]string) (*routersession.DirectRPCResponse, error) {
	if c.refuse.Load() {
		return nil, errPollRefusedForTest
	}
	return c.pollNowConn.SendRequest(ctx, data, headers)
}

type pollOutcome struct {
	url string
	err error
}

type pollOutcomeSink struct {
	mu       sync.Mutex
	outcomes []pollOutcome
}

func (s *pollOutcomeSink) record(url string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outcomes = append(s.outcomes, pollOutcome{url, err})
}

func (s *pollOutcomeSink) since(n int) []pollOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]pollOutcome(nil), s.outcomes[n:]...)
}

func (s *pollOutcomeSink) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.outcomes)
}

// Every poll's outcome reaches OnPollOutcome with the poll's own error: nil on a clean poll, the
// transport's error on a failed one. Removing the hook's call in GetOrCreateTracker fails this.
func TestOnPollOutcome_ReportsEveryPollWithItsError_MAG6269(t *testing.T) {
	ensureRandSeeded()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const url = "http://eth-poll-outcome:8545"
	sink := &pollOutcomeSink{}
	m := NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
		ChainParser:      newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC),
		ChainID:          "ETH1",
		ApiInterface:     spectypes.APIInterfaceJsonRPC,
		AverageBlockTime: time.Minute, // the timer never fires within the test: every poll below is PollNow's
		BlocksToSave:     1,
		OnPollOutcome:    sink.record,
	})
	require.NotNil(t, m)
	t.Cleanup(m.Stop)
	conn := &refusingPollConn{pollNowConn: &pollNowConn{url: url}}
	conn.block.Store(1000)
	_, err := m.GetOrCreateTracker("", &routersession.Endpoint{NetworkAddress: url, Enabled: true}, conn)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		state, _, exists := m.GetTrackerState(url)
		return exists && state == EndpointChainTrackerPolling
	}, 10*time.Second, 20*time.Millisecond)

	before := sink.len()
	conn.refuse.Store(true)
	_, polled, pollErr := m.PollNow(ctx, url)
	require.True(t, polled)
	require.Error(t, pollErr)
	conn.refuse.Store(false)
	conn.block.Store(1001)
	_, polled, pollErr = m.PollNow(ctx, url)
	require.True(t, polled)
	require.NoError(t, pollErr)

	outcomes := sink.since(before)
	require.Len(t, outcomes, 2, "one outcome per poll")
	require.Equal(t, url, outcomes[0].url)
	require.ErrorIs(t, outcomes[0].err, errPollRefusedForTest, "a failed poll reports its own error, for the refusal path to read")
	require.Equal(t, url, outcomes[1].url)
	require.NoError(t, outcomes[1].err, "a clean poll reports nil")
}
