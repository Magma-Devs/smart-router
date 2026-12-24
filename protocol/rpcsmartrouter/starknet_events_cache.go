package rpcsmartrouter

import (
	"math"
	"strconv"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/tidwall/gjson"
)

// starknetEventsMethod reads the events that match a filter, one page at a time. A reply that has
// more to read after it carries a continuation_token, which the caller sends back for the next page.
//
// Such a page can be settled whatever the filter's end is, a tag or no end included. Pathfinder and
// Juno write the token as "<block>-<offset>", the block they resume from and the events of it
// already read, so the page is what the filter matches from its start up to that point and nothing
// later. Once the token's block is final, the page never changes. A page with no token ran to the
// end of what its node had, and a later event would be missing from it.
//
// The spec resolves the method to LATEST by default, because it names no block the router's block
// parsing reads. Keyed under the tip, a page would be missed as soon as the tip moved, although a
// caller that scans the same range again asks for the same settled page.
const starknetEventsMethod = "starknet_getEvents"

// starknetEventsStart returns the block a starknet_getEvents filter starts at, and whether that
// start is fixed: a block number, a block hash, or no start, which is the chain's first block. The
// block of a hash is not known here and reads as 0. A start at a tag (latest, pre_confirmed,
// l1_accepted) moves with the chain, so the same request asks for other pages over time. Params
// this cannot read, a batch's included, are not fixed.
func starknetEventsStart(protocolMessage chainlib.ProtocolMessage) (block int64, fixed bool) {
	var filter map[string]any
	switch params := protocolMessage.GetRPCMessage().GetParams().(type) {
	case []any:
		if len(params) != 1 {
			return 0, false
		}
		filter, _ = params[0].(map[string]any)
	case map[string]any:
		filter, _ = params["filter"].(map[string]any)
	}
	if filter == nil {
		return 0, false
	}
	start := filter["from_block"]
	if start == nil {
		return 0, true
	}
	id, isObject := start.(map[string]any)
	if !isObject || len(id) != 1 {
		return 0, false
	}
	if hash, isString := id["block_hash"].(string); isString {
		return 0, hash != ""
	}
	number, isNumber := id["block_number"].(float64)
	if !isNumber || number < 0 || number != math.Trunc(number) || number > 1<<53 {
		return 0, false
	}
	return int64(number), true
}

// starknetEventsPageSettled reports whether reply is a page that can no longer change: its token
// names a block that is at or after the filter's start and final by the router's gated tip, and
// every event in it is at or below that block. An event that names no block is in one that is still
// being built. A token of any other form, and a reply that cannot be read, settle nothing.
func starknetEventsPageSettled(reply []byte, start, trackedLatestBlock, finalizationDistance int64) bool {
	if !gjson.ValidBytes(reply) {
		return false
	}
	page := gjson.GetBytes(reply, "result")
	token := page.Get("continuation_token")
	if token.Type != gjson.String {
		return false
	}
	end, ok := starknetEventsTokenBlock(token.Str)
	if !ok || end < start || !byHashFinalized(end, trackedLatestBlock, finalizationDistance) {
		return false
	}
	events := page.Get("events")
	if !events.IsArray() {
		return false
	}
	settled := true
	events.ForEach(func(_, event gjson.Result) bool {
		block := event.Get("block_number")
		settled = block.Type == gjson.Number && block.Int() <= end
		return settled
	})
	return settled
}

// starknetEventsTokenBlock reads the block out of a "<block>-<offset>" token, both in digits.
func starknetEventsTokenBlock(token string) (int64, bool) {
	block, offset, found := strings.Cut(token, "-")
	if !found {
		return 0, false
	}
	number, err := strconv.ParseUint(block, 10, 63)
	if err != nil {
		return 0, false
	}
	if _, err := strconv.ParseUint(offset, 10, 64); err != nil {
		return 0, false
	}
	return int64(number), true
}
