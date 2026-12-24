package rpcsmartrouter

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

// The flag is registered on the shipped command with its default, reads from the command line and
// the config file, and refuses what is not a share of one block.
func TestCacheLatestBlockShareFlag(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		yaml    string
		want    float64
		wantErr bool
	}{
		{name: "default is off", want: 0},
		{name: "half a block", args: []string{"--cache-latest-block-share=0.5"}, want: 0.5},
		{name: "a whole block", args: []string{"--cache-latest-block-share=1"}, want: 1},
		{name: "zero is off", args: []string{"--cache-latest-block-share=0"}, want: 0},
		{name: "config file", yaml: "cache-latest-block-share: 0.25\n", want: 0.25},
		{name: "more than a block", args: []string{"--cache-latest-block-share=1.01"}, wantErr: true},
		{name: "config file, more than a block", yaml: "cache-latest-block-share: 4\n", wantErr: true},
		{name: "negative", args: []string{"--cache-latest-block-share=-0.5"}, wantErr: true},
		{name: "not a number", args: []string{"--cache-latest-block-share=NaN"}, wantErr: true},
		{name: "config file, a word", yaml: "cache-latest-block-share: half\n", wantErr: true},
		{name: "config file, a duration", yaml: "cache-latest-block-share: 6s\n", wantErr: true},
		{name: "config file, empty", yaml: "cache-latest-block-share: \"\"\n", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			viper.Reset()
			t.Cleanup(viper.Reset)
			cmd := CreateRPCSmartRouterCobraCommand()
			flag := cmd.Flags().Lookup(common.CacheLatestBlockShareFlagName)
			require.NotNil(t, flag, "the shipped command registers --%s", common.CacheLatestBlockShareFlagName)
			require.Equal(t, "0", flag.DefValue, "the hold is off unless the flag carries a value")

			require.NoError(t, cmd.Flags().Parse(tc.args))
			require.NoError(t, viper.BindPFlags(cmd.Flags()))
			if tc.yaml != "" {
				path := filepath.Join(t.TempDir(), "smartrouter.yml")
				require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o600))
				viper.SetConfigFile(path)
				require.NoError(t, viper.ReadInConfig())
			}

			got, err := cacheLatestBlockShareFrom(viper.GetViper())
			if tc.wantErr {
				require.ErrorContains(t, err, common.CacheLatestBlockShareFlagName)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// The hold is the share of the block time the spec states. Off, or on a chain whose spec states no
// block time, the writer asks for nothing. On a chain whose blocks are shorter than the
// non-finalized floor the store keeps the floor: the ask never shortens a lifetime.
func TestLatestAnswerHold(t *testing.T) {
	require.Equal(t, 6500*time.Millisecond, latestAnswerHold(0.5, 13*time.Second))
	require.Equal(t, 13*time.Second, latestAnswerHold(1, 13*time.Second))
	require.Zero(t, latestAnswerHold(0, 13*time.Second), "off")
	require.Zero(t, latestAnswerHold(-1, 13*time.Second), "off")
	require.Zero(t, latestAnswerHold(1, 0), "a spec with no block time")
	require.Zero(t, latestAnswerHold(1, -time.Second), "a block time that is no time asks for nothing, not for a negative hold")
	require.Equal(t, 13*time.Second, latestAnswerHold(7, 13*time.Second), "never past one block")

	policy, fastBlock := core.DefaultPolicy(), 200*time.Millisecond
	floor := policy.ForChain(fastBlock)
	require.Greater(t, floor, fastBlock, "the floor already covers more than one such block")
	require.Equal(t, floor, policy.KeptFor(floor, latestAnswerHold(1, fastBlock)))
}

// The router asks for the hold only when it files a fresh answer under the newest block. A numbered
// block, an answer keyed by the object it names, and a copy written back from the secondary tier,
// whose age this router does not know, keep the lifetime the store gives them.
func TestOnlyAFreshAnswerAboutTheNewestBlockIsHeld(t *testing.T) {
	parser := ethJsonRPCParser(t)
	_, blockTime, _, _ := parser.ChainBlockStats()
	require.Positive(t, blockTime)
	const deepHash = "0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"
	const tipHex = "0x1312d00"
	balanceAt := func(block string) string {
		return ethRequest("eth_getBalance", `["`+decisionAddress+`","`+block+`"]`)
	}
	transactionIn := func(block string) string {
		return `{"jsonrpc":"2.0","id":1,"result":{"hash":"` + deepHash + `","blockNumber":"` + block + `"}}`
	}
	tip := decisionTip

	for name, tc := range map[string]struct {
		share    float64
		body     string
		reply    string
		resolved *int64
		want     time.Duration
	}{
		"the newest block, a whole block":                {1, balanceAt("latest"), decisionBalance, nil, blockTime},
		"the newest block, half a block":                 {0.5, balanceAt("latest"), decisionBalance, nil, blockTime / 2},
		"the block number":                               {1, ethRequest("eth_blockNumber", `[]`), `{"jsonrpc":"2.0","id":1,"result":"` + tipHex + `"}`, nil, blockTime},
		"the newest block, the hold off":                 {0, balanceAt("latest"), decisionBalance, nil, 0},
		"a numbered block at the tip":                    {1, balanceAt(tipHex), decisionBalance, nil, 0},
		"a numbered block far below the tip":             {1, balanceAt("0x64"), decisionBalance, nil, 0},
		"a transaction in the newest block, by its hash": {1, ethRequest("eth_getTransactionByHash", `["`+deepHash+`"]`), transactionIn(tipHex), nil, 0},
		"a copy written back from the secondary tier":    {1, balanceAt("latest"), decisionBalance, &tip, 0},
	} {
		t.Run(name, func(t *testing.T) {
			server := ethDecisionServer(parser)
			server.cacheLatestBlockShare = tc.share
			backend, _ := server.cache.(*recordingCacheBackend)

			server.tryCacheWriteResolved(context.Background(), ethProtocolMessage(t, parser, tc.body, decisionTip), decisionReply(tc.reply), tc.resolved)

			require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 10*time.Millisecond)
			require.Equal(t, tc.want, time.Duration(backend.recorded()[0].GetKeepFor()))
		})
	}
}

// Two readers ask for a balance at the newest block, seconds apart. With the hold off the second is
// served from the cache only inside the chain's short lifetime. With a hold it is served for that
// share of a block while the router's tip stands still, and never once the tip has moved.
func TestAnAnswerAboutTheNewestBlockIsServedForItsShareOfABlock(t *testing.T) {
	rand.InitRandomSeed()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	parser := ethJsonRPCParser(t)
	_, blockTime, _, _ := parser.ChainBlockStats()
	short := core.DefaultPolicy().ForChain(blockTime)
	require.Less(t, 2*short, blockTime/2, "the waits below sit between the short lifetime and half a block")
	request := ethRequest("eth_getBalance", `["`+decisionAddress+`","latest"]`)

	for name, tc := range map[string]struct {
		share        float64
		wait         time.Duration
		tipMoved     bool
		servedByNode int64
	}{
		"off, a moment later":                              {0, 0, false, 1},
		"off, past the short lifetime":                     {0, 2 * short, false, 2},
		"a whole block, past the short lifetime":           {1, 2 * short, false, 1},
		"a whole block, most of a block later":             {1, blockTime - time.Second, false, 1},
		"a whole block, after the block":                   {1, blockTime + time.Second, false, 2},
		"a whole block, the tip moved a moment later":      {1, 0, true, 2},
		"half a block, before half a block":                {0.5, blockTime/2 - time.Second, false, 1},
		"half a block, after half a block":                 {0.5, blockTime/2 + time.Second, false, 2},
		"a share under the short lifetime changes nothing": {0.01, 2 * short, false, 2},
	} {
		t.Run(name, func(t *testing.T) {
			hits, server, _ := newRefusalTestServerForChain(t, "ETH1", parser, logs, refusalReply{200, decisionBalance}, refusalReply{200, decisionBalance})
			cache, valkey := valkeyCacheForTest(t)
			server.cache = cache
			server.cacheLatestBlockShare = tc.share
			asked := func() int64 { h := loadRefusalHits(hits); return h[0] + h[1] }

			server.chainState = freshTip("ETH1", decisionTip)
			_, err := sendRelayEnd(t, server, 9200, relayEndShortWait, "", request)
			require.NoError(t, err)
			require.Equal(t, int64(1), asked())
			require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)

			if tc.wait > 0 {
				valkey.FastForward(tc.wait)
			}
			if tc.tipMoved {
				server.chainState = freshTip("ETH1", decisionTip+1)
			}
			second, err := sendRelayEnd(t, server, 9201, relayEndShortWait, "", strings.Replace(request, `"id":1`, `"id":7`, 1))
			require.NoError(t, err)
			require.Equal(t, tc.servedByNode, asked())
			if tc.servedByNode == 1 {
				require.JSONEq(t, strings.Replace(decisionBalance, `"id":1`, `"id":7`, 1), string(second.Reply.Data))
			}
		})
	}
}
