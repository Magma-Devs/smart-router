package cache

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	relaytypes "github.com/magma-Devs/smart-router/types/relay"
)

// When an answer was written comes back with it from either store, and an entry whose writer gave no
// time says nothing.
func TestWrittenAtComesBackWithTheEntry(t *testing.T) {
	const written = int64(1_800_000_000_123)
	for name, tc := range map[string]struct {
		finalized bool
		writtenAt int64
	}{
		"not final":               {false, written},
		"final":                   {true, written},
		"a writer that says none": {false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			srv, hash := newCacheServerForTest(t), []byte("hash-written-at")
			_, err := srv.SetRelay(context.Background(), &relaytypes.RelayCacheSet{
				RequestHash: hash, ChainId: "COSMOSHUB", RequestedBlock: 100, SeenBlock: 100,
				Response:  &relaytypes.RelayReply{Data: []byte(`{"result":"0x64"}`), LatestBlock: 100},
				Finalized: tc.finalized, AverageBlockTime: int64(15 * time.Second), WrittenAt: tc.writtenAt,
			})
			require.NoError(t, err)
			srv.CacheServer.tempCache.Wait()
			srv.CacheServer.finalizedCache.Wait()

			reply, err := getRelayForTest(srv, hash, 100)
			require.NoError(t, err)
			require.NotNil(t, reply.GetReply())
			require.Equal(t, tc.writtenAt, reply.GetWrittenAt())
		})
	}
}
