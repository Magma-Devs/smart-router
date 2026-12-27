package routersession

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A reflection stream's trailer is grpc's to fill, from a goroutine of its own, as the stream ends.
// Counting a session on rpc_endpoint_internal_operations_total (MAG-4563) reads only whether the
// session tried a stream, never the trailer, so a session that ends as its deadline ends its stream
// reads nothing grpc may still be writing. Run under -race: 4000 lookups of a name the node does not
// describe, each returning an error, with deadlines from 100µs to 2.1ms so many end mid-stream.
// Reading the trailer on each errored request raced grpc's write of it here.
func TestLookupReflectionSymbol_ADeadlineMidStreamRacesNothing(t *testing.T) {
	g, outcomes := observedConnOver(t, startHealthNode(t, true))

	for i := range 4000 {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Microsecond+time.Duration(i%21)*100*time.Microsecond)
		_, err := g.lookupReflectionSymbol(ctx, "routertest.absent.v1.Query")
		cancel()
		require.Error(t, err, "the node does not describe the name")
	}
	succeeded, failed := outcomes.counts()
	require.Zero(t, succeeded, "every lookup returned an error")
	require.Positive(t, failed, "premise: the lookups reached the node")
}
