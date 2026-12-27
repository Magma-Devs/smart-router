package routersession

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The pause that scatters the chains' probes after an epoch update is not the caller's to wait out:
// the router calls UpdateAllProviders with its own lock held (MAG-6714). Twenty updates that each
// waited out a pause of up to 500ms would take about five seconds.
func TestUpdateAllProviders_DoesNotWaitOutTheProbePause(t *testing.T) {
	csm := CreateConsumerSessionManager()
	const updates = 20
	start := time.Now()
	for epoch := uint64(1); epoch <= updates; epoch++ {
		require.NoError(t, csm.UpdateAllProviders(epoch, createPairingList("", true), nil))
	}
	require.Less(t, time.Since(start), 2*time.Second)
}
