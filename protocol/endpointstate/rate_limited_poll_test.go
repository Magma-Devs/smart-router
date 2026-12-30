package endpointstate

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A poll the node refused for rate is flagged: the node answered, so the poll is not evidence that it is
// down (MAG-6881). Any other outcome clears the flag.
func TestPollObservation_ARateRefusalIsNotAnUnansweredPoll(t *testing.T) {
	const url = "http://rate-limited:8545"
	m := newPollBlockMonitor(t, &pollBlockSink{})
	gen := m.registerGenForTest(url)
	start := time.Now()
	for i, poll := range []struct {
		name       string
		block      int64
		err        error
		limited    bool
		unanswered bool
	}{
		{"a 429", 0, fmt.Errorf("poll: %w", common.RateLimited(nil, time.Minute)), true, false},
		{"a 503", 0, errors.New("503"), false, true},
		{"an HTTP/2 server asking for calm", 0, errors.New("http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=ENHANCE_YOUR_CALM, debug=\"\""), true, false},
		{"no method definition", 0, fmt.Errorf("poll: %w", routersession.ErrNoMethodDescriptor), false, false},
		{"a reply with no block", 0, nil, false, true},
		{"another 429", 0, common.RateLimited(nil, 0), true, false},
		{"an answer", 100, nil, false, false},
	} {
		m.recordPollObservation(url, gen, poll.block, 0, poll.err, start.Add(time.Duration(i)*time.Millisecond))
		obs, ok := m.GetObservation(url)
		require.True(t, ok)
		require.Equal(t, poll.limited, obs.LastPollRateLimited, poll.name)
		require.Equal(t, poll.unanswered, obs.PollUnanswered(), poll.name)
	}
}
