package routersession

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A provider's used compute units are read without its lock (atomicReadUsedComputeUnits, by the
// provider sorts) while a relay reserves them and another gives them back. Under -race, a plain
// store in either writer beside that atomic read is reported as a data race (MAG-6381).
func TestUsedComputeUnits_AtomicReadBesideWrites(t *testing.T) {
	cswp := &ConsumerSessionsWithProvider{MaxComputeUnits: 1 << 40}
	const rounds = 1000
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			assert.NoError(t, cswp.addUsedComputeUnits(3, 0))
			assert.NoError(t, cswp.decreaseUsedComputeUnits(3))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			// Never more than the one reservation the writer holds at a time.
			assert.LessOrEqual(t, cswp.atomicReadUsedComputeUnits(), uint64(3))
		}
	}()
	wg.Wait()
	require.Zero(t, cswp.atomicReadUsedComputeUnits(), "every reservation was given back")
	require.ErrorIs(t, cswp.decreaseUsedComputeUnits(1), NegativeComputeUnitsAmountError, "nothing is left to give back")
}
