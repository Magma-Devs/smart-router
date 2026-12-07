package routersession

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// BenchmarkGetValidConsumerSessionsAtLevel is one session selection, whose "Choosing providers" line
// is written at debug and dropped at info.
//
//	go test ./protocol/routersession/ -run '^$' -bench GetValidConsumerSessionsAtLevel -benchmem -count 5 -p 1
func BenchmarkGetValidConsumerSessionsAtLevel(b *testing.B) {
	csm := CreateConsumerSessionManager()
	if err := csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil); err != nil {
		b.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // let probes finish
	ctx := utils.WithUniqueIdentifier(context.Background(), 777)
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	b.Cleanup(func() { utils.SetGlobalLoggingLevel("debug"); restore() })
	for _, level := range []string{"info", "debug"} {
		utils.SetGlobalLoggingLevel(level)
		utils.SetStdLogger(zerolog.New(io.Discard))
		b.Run(level, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				ignored := &ignoredProviders{providers: map[string]struct{}{}, currentEpoch: firstEpochHeight}
				if _, err := csm.getValidConsumerSessionsWithProvider(ctx, 1, ignored, cuForFirstRequest, servicedBlockNumber, "", nil, nil, common.NO_STATE, 0, "", "", 0, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
