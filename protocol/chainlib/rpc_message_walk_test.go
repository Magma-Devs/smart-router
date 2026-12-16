package chainlib

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// The walk's two JSON-RPC rules stay off Tendermint. In a JSON-RPC batch, an element at block 0
// joins the earliest block as the chain's first block (EARLIEST_BLOCK); a Tendermint height of 0
// keeps its own meaning. Only a JSON-RPC eth_call deep behind the head asks for archive.
func TestRPCMessageWalk_JSONRPCRulesStayOffTendermint(t *testing.T) {
	const tip = 1_000_000
	// One block deeper than the eth_call rule's depth, and well short of the spec rule's.
	deep := uint64(tip - ethCallArchiveBlockDepth - 1)
	for _, iface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
		t.Run(iface, func(t *testing.T) {
			byArg := func(name, arg string) *spectypes.Api {
				return &spectypes.Api{
					Name: name, Enabled: true, ComputeUnits: 1,
					BlockParsing: spectypes.BlockParser{ParserFunc: spectypes.PARSER_FUNC_PARSE_BY_ARG, ParserArg: []string{arg}, DefaultValue: "latest"},
				}
			}
			collection := &spectypes.ApiCollection{
				Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: iface},
				Extensions: []*spectypes.Extension{{Name: extensionslib.ArchiveExtension, Rule: &spectypes.Rule{Block: 1000}}},
			}
			var cp ChainParser
			var base *BaseChainParser
			if iface == spectypes.APIInterfaceJsonRPC {
				p := &JsonRPCChainParser{}
				cp, base = p, &p.BaseChainParser
			} else {
				p := &TendermintChainParser{}
				cp, base = p, &p.BaseChainParser
			}
			base.serverApis = map[ApiKey]ApiContainer{
				{Name: "probe"}:    {api: byArg("probe", "0")},
				{Name: "eth_call"}: {api: byArg("eth_call", "1")},
			}
			base.apiCollections = map[CollectionKey]*spectypes.ApiCollection{{}: collection}
			base.SetPolicyFromAddonAndExtensionMap(map[string]struct{}{extensionslib.ArchiveExtension: {}})
			parse := func(body string) ChainMessage {
				t.Helper()
				msg, err := cp.ParseMsg("", []byte(body), "", nil, extensionslib.ExtensionInfo{LatestBlock: tip})
				require.NoError(t, err)
				return msg
			}

			batch := parse(`[{"jsonrpc":"2.0","id":1,"method":"probe","params":["0x0"]},{"jsonrpc":"2.0","id":2,"method":"probe","params":["0x10"]}]`)
			latest, earliest := batch.RequestedBlock()
			require.Equal(t, int64(0x10), latest)
			ethCall := parse(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x1111111111111111111111111111111111111111"},"0x%x"]}`, deep))
			if iface == spectypes.APIInterfaceJsonRPC {
				require.Equal(t, spectypes.EARLIEST_BLOCK, earliest, "a JSON-RPC element at block 0 is the chain's first block")
				require.Len(t, ethCall.GetExtensions(), 1, "a deep JSON-RPC eth_call goes to archive")
				require.Equal(t, extensionslib.ArchiveExtension, ethCall.GetExtensions()[0].Name)
			} else {
				// The height-0 element leaves the earliest block at 0, which RequestedBlock reads as
				// unset, so the batch reports its newest block, as it did before the walks were shared.
				require.Equal(t, int64(0x10), earliest, "a Tendermint height of 0 is not turned into the chain's first block")
				require.Empty(t, ethCall.GetExtensions(), "the eth_call archive rule is JSON-RPC's own")
			}
		})
	}
}

// A one-element array remains a batch. Tendermint retains its method directive
// for local control operations; JSON-RPC retains its existing no-directive policy.
func TestRPCBatchRetainsInterfaceDirectivePolicy(t *testing.T) {
	for _, tag := range []spectypes.FUNCTION_TAG{spectypes.FUNCTION_TAG_UNSUBSCRIBE_ALL, spectypes.FUNCTION_TAG_GET_BLOCKNUM} {
		for _, iface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
			t.Run(iface+"/"+tag.String(), func(t *testing.T) {
				api := &spectypes.Api{
					Name: "probe", Enabled: true, ComputeUnits: 7,
					BlockParsing: spectypes.BlockParser{ParserFunc: spectypes.PARSER_FUNC_DEFAULT, ParserArg: []string{"latest"}},
				}
				collection := &spectypes.ApiCollection{
					Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: iface},
					ParseDirectives: []*spectypes.ParseDirective{{ApiName: "probe", FunctionTag: tag}},
				}
				var cp ChainParser
				var base *BaseChainParser
				if iface == spectypes.APIInterfaceJsonRPC {
					p := &JsonRPCChainParser{}
					cp, base = p, &p.BaseChainParser
				} else {
					p := &TendermintChainParser{}
					cp, base = p, &p.BaseChainParser
				}
				base.serverApis = map[ApiKey]ApiContainer{{Name: "probe"}: {api: api, collectionKey: CollectionKey{}}}
				base.apiCollections = map[CollectionKey]*spectypes.ApiCollection{{}: collection}

				single, err := cp.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"probe","params":[]}`), "", nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err)
				require.NotNil(t, single.GetParseDirective(), "standalone calls retain the method directive")
				for _, body := range []string{
					`[{"jsonrpc":"2.0","id":1,"method":"probe","params":[]}]`,
					`[{"jsonrpc":"2.0","id":1,"method":"probe","params":[]},{"jsonrpc":"2.0","id":2,"method":"probe","params":[]}]`,
				} {
					batch, err := cp.ParseMsg("", []byte(body), "", nil, extensionslib.ExtensionInfo{})
					require.NoError(t, err)
					require.True(t, batch.IsBatch())
					if iface == spectypes.APIInterfaceTendermintRPC && batch.GetApi().Name == "probe" {
						require.Equal(t, tag, batch.GetParseDirective().FunctionTag)
					} else {
						require.Nil(t, batch.GetParseDirective())
					}
				}
			})
		}
	}
}

// Each parser hands the walk its own inputs and keeps what the walk returns: JSON-RPC its internal
// path and its batch error checker, both parsers the used-default flag, and both refuse a batch whose
// methods come from two add-ons.
func TestRPCMessageWalk_EachParserKeepsItsInputsAndResults(t *testing.T) {
	for _, iface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
		t.Run(iface, func(t *testing.T) {
			api := func(name string, computeUnits uint64) *spectypes.Api {
				return &spectypes.Api{
					Name: name, Enabled: true, ComputeUnits: computeUnits,
					BlockParsing: spectypes.BlockParser{ParserFunc: spectypes.PARSER_FUNC_PARSE_BY_ARG, ParserArg: []string{"0"}, DefaultValue: "latest"},
				}
			}
			collection := func(internalPath, addon string) *spectypes.ApiCollection {
				return &spectypes.ApiCollection{Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: iface, InternalPath: internalPath, AddOn: addon}}
			}
			var cp ChainParser
			var base *BaseChainParser
			if iface == spectypes.APIInterfaceJsonRPC {
				p := &JsonRPCChainParser{}
				cp, base = p, &p.BaseChainParser
			} else {
				p := &TendermintChainParser{}
				cp, base = p, &p.BaseChainParser
			}
			base.serverApis = map[ApiKey]ApiContainer{
				{Name: "probe"}:                        {api: api("probe", 1)},
				{Name: "probe", InternalPath: "/path"}: {api: api("probe", 2), collectionKey: CollectionKey{InternalPath: "/path"}},
				{Name: "debug_probe"}:                  {api: api("debug_probe", 3), collectionKey: CollectionKey{Addon: "debug"}},
				{Name: "trace_probe"}:                  {api: api("trace_probe", 4), collectionKey: CollectionKey{Addon: "trace"}},
			}
			base.apiCollections = map[CollectionKey]*spectypes.ApiCollection{
				{}:                      collection("", ""),
				{InternalPath: "/path"}: collection("/path", ""),
				{Addon: "debug"}:        collection("", "debug"),
				{Addon: "trace"}:        collection("", "trace"),
			}
			base.internalPaths = map[string]InternalPath{"/path": {Path: "/path", Enabled: true, ApiInterface: iface}}
			parse := func(url, body string) (ChainMessage, error) {
				return cp.ParseMsg(url, []byte(body), "", nil, extensionslib.ExtensionInfo{})
			}

			named, err := parse("", `[{"jsonrpc":"2.0","id":1,"method":"probe","params":["0x10"]}]`)
			require.NoError(t, err)
			require.False(t, named.GetUsedDefaultValue(), "an element that names its block did not use the default")
			defaulted, err := parse("", `[{"jsonrpc":"2.0","id":1,"method":"probe","params":[]}]`)
			require.NoError(t, err)
			require.True(t, defaulted.GetUsedDefaultValue())

			_, err = parse("", `[{"jsonrpc":"2.0","id":1,"method":"debug_probe","params":[]},{"jsonrpc":"2.0","id":2,"method":"trace_probe","params":[]}]`)
			require.ErrorContains(t, err, "multiple addons")
			require.ErrorIs(t, err, ErrBatchSpansAddOns, "the listener refuses it with 400 REQUEST_REFUSED (MAG-5247)")

			// An app error inside a result is the node's error on Tendermint and an answer on JSON-RPC.
			appError := []byte(`[{"jsonrpc":"2.0","id":1,"result":{"response":{"code":22,"log":"account not found"}}}]`)
			hasErr, _ := named.CheckResponseError(appError, http.StatusOK)
			require.Equal(t, iface == spectypes.APIInterfaceTendermintRPC, hasErr)

			if iface == spectypes.APIInterfaceJsonRPC {
				onPath, err := parse("/path", `{"jsonrpc":"2.0","id":1,"method":"probe","params":[]}`)
				require.NoError(t, err)
				require.Equal(t, "/path", onPath.GetApiCollection().CollectionData.InternalPath, "a JSON-RPC request is read on its internal path")
				require.Equal(t, uint64(2), onPath.GetApi().ComputeUnits)
			}
		})
	}
}
