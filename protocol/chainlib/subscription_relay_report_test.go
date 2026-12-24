package chainlib

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A request that takes over another's walk (a replacement's, MAG-6553) holds that walk's last sent
// try as its own and counts its tries, until a try of its own replaces it; a walk that sent nothing
// leaves the record as it was.
func TestSubscriptionUpstream_TookOver(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	refused := errors.New("dial timeout")
	walk := SubscriptionUpstreamRecord{Upstream: "node-b", Sent: true, SentTo: "node-b", SentAt: at, Latency: time.Second, Err: refused, Tries: 2}

	t.Run("the walk's last try stands as the request's", func(t *testing.T) {
		upstream := SubscriptionUpstreamFrom(WithSubscriptionUpstream(context.Background()))
		upstream.TookOver(walk)
		require.Equal(t, walk, upstream.Record())
	})

	t.Run("a try of the request's own replaces it and is counted after it", func(t *testing.T) {
		upstream := SubscriptionUpstreamFrom(WithSubscriptionUpstream(context.Background()))
		upstream.TookOver(walk)
		upstream.Sent("node-a", at.Add(time.Second), time.Millisecond, nil)
		record := upstream.Record()
		require.Equal(t, "node-a", record.SentTo)
		require.NoError(t, record.Err)
		require.Equal(t, 3, record.Tries)
	})

	t.Run("a walk that sent nothing records nothing", func(t *testing.T) {
		upstream := SubscriptionUpstreamFrom(WithSubscriptionUpstream(context.Background()))
		upstream.TookOver(SubscriptionUpstreamRecord{})
		require.Equal(t, SubscriptionUpstreamRecord{}, upstream.Record())
	})

	t.Run("no record on the context records nothing", func(t *testing.T) {
		var upstream *SubscriptionUpstream
		upstream.TookOver(walk)
		require.Equal(t, SubscriptionUpstreamRecord{}, upstream.Record())
	})
}
