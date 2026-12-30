package rpcsmartrouter

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

const (
	starknetTip      = int64(1_000_000) // STRK finalizes six blocks behind it
	starknetSettled  = `{"jsonrpc":"2.0","id":1,"result":{"events":[],"continuation_token":"750000-0"}}`
	starknetTailPage = `{"jsonrpc":"2.0","id":1,"result":{"events":[]}}`
	// The node that answered is behind the router and is still building block 750000: its event names
	// the block's number and no hash, and the token resumes inside that block.
	starknetBuildingPage = `{"jsonrpc":"2.0","id":1,"result":{"events":[{"from_address":"0x1","keys":[],"data":[],"block_number":750000,"transaction_hash":"0x7"}],"continuation_token":"750000-1"}}`
	// The node that answered prunes its history and started its scan at its own earliest block: the
	// event is of a final block, and before the block the request starts at.
	starknetEarlyPage = `{"jsonrpc":"2.0","id":1,"result":{"events":[{"from_address":"0x1","keys":[],"data":[],"block_hash":"0x5c5","block_number":699999,"transaction_hash":"0x7"}],"continuation_token":"750000-0"}}`
)

func starknetEventsRequest(filter string) string {
	return ethRequest(starknetEventsMethod, `[`+filter+`]`)
}

// starknetMessage parses body the way the listener does, on the real STRK spec.
func starknetMessage(t *testing.T, parser chainlib.ChainParser, url, body string) chainlib.ProtocolMessage {
	t.Helper()
	server := &RPCSmartRouterServer{chainParser: parser, listenEndpoint: &routersession.RPCEndpoint{ChainID: "STRK", ApiInterface: spectypes.APIInterfaceJsonRPC}, chainState: freshTip("STRK", starknetTip)}
	message, err := server.ParseRelay(context.Background(), url, body, http.MethodPost, "dapp", "1.2.3.4", nil)
	require.NoError(t, err)
	return message
}

func TestStarknetEventsStart(t *testing.T) {
	parser := realSpecParser(t, "STRK", spectypes.APIInterfaceJsonRPC)
	filter := func(from string) string { return starknetEventsRequest(`{` + from + `"chunk_size":100}`) }
	for name, tc := range map[string]struct {
		body  string
		start int64
		fixed bool
	}{
		"a block number":           {filter(`"from_block":{"block_number":700000},`), 700000, true},
		"the first block":          {filter(`"from_block":{"block_number":0},`), 0, true},
		"a block hash":             {filter(`"from_block":{"block_hash":"0x3c26"},`), 0, true},
		"no start":                 {filter(``), 0, true},
		"a null start":             {filter(`"from_block":null,`), 0, true},
		"the end at a tag":         {filter(`"from_block":{"block_number":5},"to_block":"latest",`), 5, true},
		"params by name":           {ethRequest(starknetEventsMethod, `{"filter":{"from_block":{"block_number":5},"chunk_size":1}}`), 5, true},
		"latest":                   {filter(`"from_block":"latest",`), 0, false},
		"pre_confirmed":            {filter(`"from_block":"pre_confirmed",`), 0, false},
		"l1_accepted":              {filter(`"from_block":"l1_accepted",`), 0, false},
		"a number and a hash":      {filter(`"from_block":{"block_number":5,"block_hash":"0x1"},`), 0, false},
		"an empty block hash":      {filter(`"from_block":{"block_hash":""},`), 0, false},
		"a negative number":        {filter(`"from_block":{"block_number":-5},`), 0, false},
		"a fraction":               {filter(`"from_block":{"block_number":5.5},`), 0, false},
		"a number in text":         {filter(`"from_block":{"block_number":"5"},`), 0, false},
		"a filter that is no such": {ethRequest(starknetEventsMethod, `["latest"]`), 0, false},
		"named params, no filter":  {ethRequest(starknetEventsMethod, `{"from_block":{"block_number":5}}`), 0, false},
		"two params":               {ethRequest(starknetEventsMethod, `[{"chunk_size":1},{"chunk_size":1}]`), 0, false},
		// The request's own token: a page that resumes at the start of a block starts there. Inside a
		// block, the two node implementations count the offset differently, so the page is not kept.
		"resumed at a block's start":       {filter(`"from_block":{"block_number":700000},"continuation_token":"750000-0",`), 750000, true},
		"resumed, no start":                {filter(`"continuation_token":"750000-0",`), 750000, true},
		"resumed, a start by hash":         {filter(`"from_block":{"block_hash":"0x3c26"},"continuation_token":"750000-0",`), 750000, true},
		"a null token":                     {filter(`"from_block":{"block_number":700000},"continuation_token":null,`), 700000, true},
		"resumed inside a block":           {filter(`"from_block":{"block_number":700000},"continuation_token":"750000-17",`), 0, false},
		"resumed before the start":         {filter(`"from_block":{"block_number":700000},"continuation_token":"699999-0",`), 0, false},
		"a token of another form":          {filter(`"from_block":{"block_number":700000},"continuation_token":"eyJibG9jayI6NzUwMDAwfQ",`), 0, false},
		"a token that is a number":         {filter(`"from_block":{"block_number":700000},"continuation_token":750000,`), 0, false},
		"resumed, a start at a tag":        {filter(`"from_block":"latest","continuation_token":"750000-0",`), 0, false},
		"a token whose block is no number": {filter(`"continuation_token":"x-0",`), 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			message := starknetMessage(t, parser, "", tc.body)
			start, fixed := starknetEventsStart(message)
			require.Equal(t, tc.fixed, fixed)
			require.Equal(t, tc.start, start)
			require.Equal(t, tc.fixed, identityKeyed(message))
		})
	}
	one := filter(`"from_block":{"block_number":5},`)
	require.False(t, identityKeyed(starknetMessage(t, parser, "", `[`+one+`,`+one+`]`)), "a batch keeps the tip's key")
	require.False(t, identityKeyed(starknetMessage(t, parser, "", `[`+one+`]`)), "a batch of one too")
	require.False(t, identityKeyed(starknetMessage(t, parser, "", ethRequest("starknet_blockNumber", `[]`))))
}

func TestStarknetEventsPageSettled(t *testing.T) {
	page := func(events, token string) string {
		return `{"jsonrpc":"2.0","id":1,"result":{"events":[` + events + `],"continuation_token":` + token + `}}`
	}
	at := func(block string) string {
		return `{"from_address":"0x1","keys":[],"data":[],"block_hash":"0x5c5","block_number":` + block + `,"transaction_hash":"0x7"}`
	}
	// An event of a block still being built, as Pathfinder and Juno write it: the block's number and
	// no hash.
	building := func(block string) string {
		return `{"from_address":"0x1","keys":[],"data":[],"block_number":` + block + `,"transaction_hash":"0x7"}`
	}
	for name, tc := range map[string]struct {
		reply string
		start int64
		want  bool
	}{
		"no events, a token in final history":   {starknetSettled, 700000, true},
		"events up to the token's block":        {page(at("749999")+","+at("750000"), `"750000-17"`), 700000, true},
		"the token at the filter's start":       {page("", `"700000-5"`), 700000, true},
		"the newest final block":                {page("", `"999994-0"`), 0, true},
		"a block that is not final yet":         {page("", `"999995-0"`), 0, false},
		"a block above the tip":                 {page("", `"1000001-0"`), 0, false},
		"no token, the end of the node's data":  {starknetTailPage, 0, false},
		"a null token":                          {page("", `null`), 0, false},
		"a token before the start":              {page("", `"699999-0"`), 700000, false},
		"an event above the token's block":      {page(at("750001"), `"750000-0"`), 0, false},
		"an event in a block still being built": {page(at("749999")+","+building("750000"), `"750000-3"`), 0, false},
		"only events of such a block":           {page(building("750000"), `"750000-1"`), 0, false},
		"an event with a null block hash":       {page(`{"from_address":"0x1","block_hash":null,"block_number":749999}`, `"750000-0"`), 0, false},
		"an event with an empty block hash":     {page(`{"from_address":"0x1","block_hash":"","block_number":749999}`, `"750000-0"`), 0, false},
		"an event that names no block":          {page(at("749999")+`,{"from_address":"0x1"}`, `"750000-0"`), 0, false},
		"an event whose block is no number":     {page(at(`"5"`), `"750000-0"`), 0, false},
		"an event before the start":             {page(at("699999")+","+at("700001"), `"750000-0"`), 700000, false},
		"an event at the start":                 {page(at("700000"), `"750000-0"`), 700000, true},
		"a token of another node's own form":    {page("", `"eyJibG9jayI6NzUwMDAwfQ"`), 0, false},
		"a token with three parts":              {page("", `"750000-0-1"`), 0, false},
		"a signed token":                        {page("", `"+750000-0"`), 0, false},
		"a token without its offset":            {page("", `"750000-"`), 0, false},
		"a token that is a number":              {page("", `750000`), 0, false},
		"no events member":                      {`{"jsonrpc":"2.0","id":1,"result":{"continuation_token":"750000-0"}}`, 0, false},
		"a node error":                          {`{"jsonrpc":"2.0","id":1,"error":{"code":33,"message":"The supplied continuation token is invalid"}}`, 0, false},
		"a reply cut short":                     {strings.TrimSuffix(starknetSettled, `}}`), 0, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, starknetEventsPageSettled([]byte(tc.reply), tc.start, starknetTip, 6))
		})
	}
	require.False(t, starknetEventsPageSettled([]byte(starknetSettled), 0, 0, 6), "no block is final while the router knows no tip")
}

// The same page is asked for again ten minutes later, a few hundred blocks on. A page that ends in
// settled history is served from the cache. Every other page is asked of a node each time, and the
// router records why it kept no copy.
func TestStarknetEventsPagesAreServedAgainOnceSettled(t *testing.T) {
	rand.InitRandomSeed()
	parser := realSpecParser(t, "STRK", spectypes.APIInterfaceJsonRPC)
	const fromBlock = `{"from_block":{"block_number":700000},"to_block":"latest","chunk_size":100}`

	for i, tc := range []struct {
		name, filter, reply string
		asked               int32
		first, second       map[string]any
	}{
		{
			"a settled page", fromBlock, starknetSettled, 1,
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "finalized"},
			map[string]any{"lookup": "hit", "key_kind": "identity"},
		},
		{
			"the last page", fromBlock, starknetTailPage, 2,
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "skipped", "write_skip": "unsettled_page"},
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "skipped", "write_skip": "unsettled_page"},
		},
		{
			"a start at a tag", `{"from_block":"l1_accepted","chunk_size":100}`, starknetSettled, 2,
			map[string]any{"lookup": "not_found", "key_kind": "latest", "write": "non_finalized"},
			map[string]any{"lookup": "not_found", "key_kind": "latest", "write": "non_finalized"},
		},
		{
			"a page with an event of a block its node is still building", fromBlock, starknetBuildingPage, 2,
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "skipped", "write_skip": "unsettled_page"},
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "skipped", "write_skip": "unsettled_page"},
		},
		{
			"a page with an event before its start", fromBlock, starknetEarlyPage, 2,
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "skipped", "write_skip": "unsettled_page"},
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "skipped", "write_skip": "unsettled_page"},
		},
		{
			"a page resumed at the start of a block", `{"from_block":{"block_number":700000},"continuation_token":"740000-0","chunk_size":100}`, starknetSettled, 1,
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "finalized"},
			map[string]any{"lookup": "hit", "key_kind": "identity"},
		},
		{
			"a page resumed inside a block", `{"from_block":{"block_number":700000},"continuation_token":"740000-17","chunk_size":100}`, starknetSettled, 2,
			map[string]any{"lookup": "not_found", "key_kind": "latest", "write": "non_finalized"},
			map[string]any{"lookup": "not_found", "key_kind": "latest", "write": "non_finalized"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taken := &atomic.Int32{}
			server, urls := newRelayEndServerWithBackups(t, "STRK", spectypes.APIInterfaceJsonRPC, parser,
				[]relayEndNode{{"node-a", ethNode(map[string]string{starknetEventsMethod: tc.reply}, 0, taken)}}, nil)
			for _, url := range urls {
				key := endpointtip.Key("STRK", spectypes.APIInterfaceJsonRPC, url)
				endpointtip.Default().Remove(key)
				t.Cleanup(func() { endpointtip.Default().Remove(key) })
			}
			cache, valkey := valkeyCacheForTest(t)
			server.cache = cache
			read := additionalCacheMetricsOf(server)
			events := captureRelayEnds(t)
			ask := func(guid uint64, tip int64, want map[string]any) *common.RelayResult {
				server.chainState = freshTip("STRK", tip)
				result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", starknetEventsRequest(tc.filter))
				require.NoError(t, err)
				object := cacheObjectOf(t, events(), guid)
				delete(object, "key")
				_, aged := object["age_ms"]
				require.Equal(t, want["lookup"] == "hit", aged, "a hit alone says its entry's age")
				delete(object, "age_ms")
				require.Equal(t, want, object)
				return result
			}

			ask(uint64(7600+2*i), starknetTip, tc.first)
			stored := 0
			if tc.first["write"] != "skipped" {
				stored = 1
			}
			require.Eventually(t, func() bool { return storedEntries(valkey) == stored }, 3*time.Second, 5*time.Millisecond)
			valkey.FastForward(10 * time.Minute)
			second := ask(uint64(7601+2*i), starknetTip+355, tc.second)

			require.JSONEq(t, tc.reply, string(second.Reply.Data))
			require.Equal(t, tc.asked, taken.Load())
			require.Equal(t, 2.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"method": starknetEventsMethod}))
		})
	}
}

// One filter asked of two versions of the API is two entries: the versions word an event
// differently, and a settled page is kept long enough for the two callers to meet.
func TestStarknetEventsPageBelongsToOneAPIVersion(t *testing.T) {
	parser := realSpecParser(t, "STRK", spectypes.APIInterfaceJsonRPC)
	keys := map[string]string{}
	for _, path := range []string{"", "/rpc/v0_8", "/rpc/v0_9", "/rpc/v0_10"} {
		message := starknetMessage(t, parser, path, starknetEventsRequest(`{"chunk_size":100}`))
		require.True(t, identityKeyed(message), path)
		key, _, err := message.HashCacheRequest("STRK")
		require.NoError(t, err)
		require.Empty(t, keys[string(key)], "%q shares a key", path)
		keys[string(key)] = fmt.Sprintf("path %q", path)
	}
}

func starknetUnsettledScene(parser chainlib.ChainParser) func(*testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
	return func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
		cache, _ := valkeyCacheForTest(t)
		server := &RPCSmartRouterServer{
			cache: cache, chainParser: parser, chainState: freshTip("STRK", starknetTip),
			listenEndpoint: &routersession.RPCEndpoint{ChainID: "STRK", ApiInterface: spectypes.APIInterfaceJsonRPC},
		}
		return server, starknetMessage(t, parser, "", starknetEventsRequest(`{"chunk_size":100}`)), &common.RelayResult{
			Reply: &pairingtypes.RelayReply{Data: []byte(starknetTailPage)}, StatusCode: http.StatusOK,
		}
	}
}

func BenchmarkStarknetEventsPageSettled(b *testing.B) {
	event := `{"from_address":"0x49d36570d4e46f48e99674bd3fcc84644ddd6b96f7c741b1562b82f9e004dc7","keys":["0x99cd8bde557814842a3121e8ddfd433a539b8c9f14bf31ebf108d12e6196e9"],"data":["0x1","0x2","0x3","0x4"],"block_hash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b2206","block_number":749999,"transaction_hash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b2206"}`
	var reply bytes.Buffer
	reply.WriteString(`{"jsonrpc":"2.0","id":1,"result":{"events":[` + event)
	for range 1023 {
		reply.WriteString("," + event)
	}
	reply.WriteString(`],"continuation_token":"750000-0"}}`)
	b.SetBytes(int64(reply.Len()))
	for b.Loop() {
		if !starknetEventsPageSettled(reply.Bytes(), 0, starknetTip, 6) {
			b.Fatal("not settled")
		}
	}
}
