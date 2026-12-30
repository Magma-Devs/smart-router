package chainlib

import (
	"context"
	"fmt"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// nullRoundRouter is a node that answers eth_getBlockByNumber as Lotus does: with the block, or, for a
// height in replies, with that reply. It records the heights it was asked for.
type nullRoundRouter struct {
	replies map[uint64]string
	asked   []uint64
}

func (r *nullRoundRouter) SendNodeMsg(_ context.Context, chainMessage ChainMessageForSend, _ []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	message, ok := chainMessage.(ChainMessage)
	if !ok {
		return nil, common.NodeUrl{}, "", fmt.Errorf("a %T is no chain message", chainMessage)
	}
	requested, _ := message.RequestedBlock()
	height := uint64(requested)
	r.asked = append(r.asked, height)
	reply, ok := r.replies[height]
	if !ok {
		reply = fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":{"number":"0x%x","hash":"0xabc%x"}}`, height, height)
	}
	return &RelayReplyWrapper{StatusCode: 200, RelayReply: &pairingtypes.RelayReply{Data: []byte(reply)}}, common.NodeUrl{}, "", nil
}

func (r *nullRoundRouter) ExtensionsSupported(string, []string) bool { return true }

func nullRoundReply(height uint64) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":{"code":12,"message":"requested epoch was a null round (%d)","data":%d}}`, height, height)
}

// A pruning check that asks for the block a fixed distance behind the head passes when that epoch is a
// null round and the node serves the one before (MAG-6400). It used to ask the same epoch three times
// and refuse the url, or its archive.
func TestPruningCheckAsksForTheEpochBeforeANullRound(t *testing.T) {
	const head, distance, target = uint64(4_333_698), uint64(1_000_000), uint64(3_333_698)
	const pruned = `{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"bad tipset height: lookback exceeds retention"}}`
	fetcher := newEthChainFetcherWithRouterErr(t, nil)
	directive, collection, ok := fetcher.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM)
	require.True(t, ok)
	byDistance := VerificationContainer{Name: "pruning", ConnectionType: collection.CollectionData.Type, ParseDirective: *directive, LatestDistance: distance}
	byValue := byDistance
	byValue.LatestDistance, byValue.Value = 0, fmt.Sprint(target)

	for _, tc := range []struct {
		name         string
		verification VerificationContainer
		head         uint64
		replies      map[uint64]string
		asked        []uint64
		passes       bool
	}{
		{"no null round", byDistance, head, nil, []uint64{target}, true},
		{"one null round", byDistance, head, map[uint64]string{target: nullRoundReply(target)}, []uint64{target, target - 1}, true},
		{
			"two in a row", byDistance, head,
			map[uint64]string{target: nullRoundReply(target), target - 1: nullRoundReply(target - 1)},
			[]uint64{target, target - 1, target - 2},
			true,
		},
		{
			"null rounds for every attempt", byDistance, head,
			map[uint64]string{target: nullRoundReply(target), target - 1: nullRoundReply(target - 1), target - 2: nullRoundReply(target - 2)},
			[]uint64{target, target - 1, target - 2},
			false,
		},
		{
			"a null round over pruned history", byDistance, head,
			map[uint64]string{target: nullRoundReply(target), target - 1: pruned},
			[]uint64{target, target - 1, target - 1},
			false,
		},
		{"another error asks for the same epoch again", byDistance, head, map[uint64]string{target: pruned}, []uint64{target, target, target}, false},
		{
			"code 12 with other words", byDistance, head,
			map[uint64]string{target: `{"jsonrpc":"2.0","id":1,"error":{"code":12,"message":"out of gas"}}`},
			[]uint64{target, target, target},
			false,
		},
		{
			"the words under another code", byDistance, head,
			map[uint64]string{target: `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"requested epoch was a null round (3333698)"}}`},
			[]uint64{target, target, target},
			false,
		},
		{"the check's height is the spec's, not a distance", byValue, head, map[uint64]string{target: nullRoundReply(target)}, []uint64{target, target, target}, false},
		{"no epoch before the first", byDistance, distance, map[uint64]string{0: nullRoundReply(0)}, []uint64{0, 0, 0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := &nullRoundRouter{replies: tc.replies}
			err := fetcher.verifyWithRetries(context.Background(), router, fetcher.chainParser, tc.verification, tc.head)
			require.Equal(t, tc.asked, router.asked)
			if tc.passes {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Equal(t, ReasonNodeError, FailureReason(err), "the failure reads as the node's error, as before")
		})
	}
}
