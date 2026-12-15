package provideroptimizer

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A provider's first score write takes the cache's asynchronous insert path, so a read straight
// after it can miss it. After WaitForPendingWrites the read must find it, for every new provider,
// which is what lets a test replay a fixed sequence of samples and get the same scores each run.
func TestWaitForPendingWrites_AProviderFirstWriteIsReadable(t *testing.T) {
	po := setupProviderOptimizer(1)

	for i := 0; i < 500; i++ {
		provider := fmt.Sprintf("provider-%d", i)
		po.AppendRelayFailure(provider)
		po.WaitForPendingWrites()

		data, found := po.getProviderData(provider)
		require.True(t, found, "%s: the first write must be readable once WaitForPendingWrites returns", provider)
		availability, err := data.Availability.Resolve()
		require.NoError(t, err)
		require.Less(t, availability, 1.0, "%s: the read must carry the failure just written, not the defaults", provider)
	}
}
