package rpcsmartrouter

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/spf13/viper"
)

// An answer about the newest block is filed under the tip the router knew when it parsed the
// request (latestCacheBlock), so a request parsed at a newer tip never finds it. While the tip
// stands still the entry's lifetime is all that ends it, and the router's tip can stand still for
// several blocks: only a poll or a block-number reply a node served moves it, never a cache hit.
// So the hold is a share of one block and stops at a whole one. Past that it would be "until the
// tip moves", which on a slow chain is an answer several blocks old.

// maxCacheLatestBlockShare is the longest hold --cache-latest-block-share takes: one block.
const maxCacheLatestBlockShare = 1.0

// cacheLatestBlockShareFrom reads --cache-latest-block-share from the flag or the config file. A
// value that is not a number from 0 to 1 is refused rather than read as 0, which would silently
// leave the hold off.
func cacheLatestBlockShareFrom(v *viper.Viper) (float64, error) {
	raw := strings.TrimSpace(v.GetString(common.CacheLatestBlockShareFlagName))
	share, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(share) || share < 0 || share > maxCacheLatestBlockShare {
		return 0, fmt.Errorf("%s must be a share of a block from 0 to %g, 0 for the chain's short lifetime: got %q", common.CacheLatestBlockShareFlagName, maxCacheLatestBlockShare, raw)
	}
	return share, nil
}

// latestAnswerHold is how long the writer of an answer filed under the newest block asks the store
// to keep it (RelayCacheSet.KeepFor): share of the chain's average block time. Zero, which asks
// for nothing, when the hold is off or the chain's spec states no block time.
func latestAnswerHold(share float64, averageBlockTime time.Duration) time.Duration {
	if share <= 0 || averageBlockTime <= 0 {
		return 0
	}
	return time.Duration(min(share, maxCacheLatestBlockShare) * float64(averageBlockTime))
}
