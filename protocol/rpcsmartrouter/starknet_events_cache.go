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

// starknetEventsStart returns the block a page of a starknet_getEvents request starts at, and
// whether that start is fixed. The filter starts at a block number, at a block hash, or at the
// chain's first block when it names no start. The block of a hash is not known here and reads as 0.
// A start at a tag (latest, pre_confirmed, l1_accepted) moves with the chain, so the same request
// asks for other pages over time. Params this cannot read, a batch's included, are not fixed.
//
// A request that carries a continuation_token of its own resumes at that token's block, and is
// fixed only when it resumes at the start of the block, "<block>-0". The two nodes count the offset
// inside a block differently: Juno counts every event of the block it passed, Pathfinder the ones
// that match the filter. A token one of them wrote, sent to the other, is answered with a page that
// repeats or drops events, and a pool can hold both. Such a page keeps the tip's key and the short
// lifetime. A token of any other form, or one before the filter's own start, is not fixed either.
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
	start, fixed := starknetEventsFilterStart(filter["from_block"])
	if !fixed {
		return 0, false
	}
	resumed := filter["continuation_token"]
	if resumed == nil {
		return start, true
	}
	token, isString := resumed.(string)
	if !isString {
		return 0, false
	}
	resumeBlock, offset, ok := starknetEventsToken(token)
	if !ok || offset != 0 || resumeBlock < start {
		return 0, false
	}
	return resumeBlock, true
}

// starknetEventsFilterStart reads a filter's from_block: the block it names, and whether it is one
// block for good.
func starknetEventsFilterStart(fromBlock any) (block int64, fixed bool) {
	if fromBlock == nil {
		return 0, true
	}
	id, isObject := fromBlock.(map[string]any)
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
// names a block that is at or after the page's start and final by the router's gated tip, and every
// event in it is in a block from that start to the token's block that the node holds as a whole.
//
// An event of a block that is still being built names the block's number and no block_hash, on
// Pathfinder and on Juno alike. Its number alone settles nothing: a node a few blocks behind the
// router is still building a block the router's tip already calls final. So every event must carry
// its block's hash. An event before the start is not of this page: a node that prunes its history
// can start the scan at its own earliest block. A token of any other form, and a reply that cannot
// be read, settle nothing.
func starknetEventsPageSettled(reply []byte, start, trackedLatestBlock, finalizationDistance int64) bool {
	if !gjson.ValidBytes(reply) {
		return false
	}
	page := gjson.GetBytes(reply, "result")
	token := page.Get("continuation_token")
	if token.Type != gjson.String {
		return false
	}
	end, _, ok := starknetEventsToken(token.Str)
	if !ok || end < start || !byHashFinalized(end, trackedLatestBlock, finalizationDistance) {
		return false
	}
	events := page.Get("events")
	if !events.IsArray() {
		return false
	}
	settled := true
	events.ForEach(func(_, event gjson.Result) bool {
		block, hash := event.Get("block_number"), event.Get("block_hash")
		settled = block.Type == gjson.Number && block.Int() >= start && block.Int() <= end &&
			hash.Type == gjson.String && hash.Str != ""
		return settled
	})
	return settled
}

// starknetEventsToken reads a "<block>-<offset>" token, both in digits.
func starknetEventsToken(token string) (block int64, offset uint64, ok bool) {
	blockDigits, offsetDigits, found := strings.Cut(token, "-")
	if !found {
		return 0, 0, false
	}
	number, err := strconv.ParseUint(blockDigits, 10, 63)
	if err != nil {
		return 0, 0, false
	}
	offset, err = strconv.ParseUint(offsetDigits, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return int64(number), offset, true
}
